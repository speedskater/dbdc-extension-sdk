//! The planner and executor of each function kind. Dropping a resource cancels its call.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use super::model::Metadata;
use super::tasks::{Scheduler, Slot};
use super::{Extension, FunctionKind, Registration};
use crate::bindings::dbdcx::functions::types::{Described, RunResult};
use crate::bindings::exports::dbdcx::functions::{federation_driver_function, scalar_function, table_function};
use crate::runtime::Error;
use crate::runtime::task::{Call, Progress};

/// The metadata of a call and the function that it names.
fn metadata<E: Extension>(bytes: Vec<u8>, kind: FunctionKind) -> Result<(&'static Registration, Metadata), Error> {
    let metadata = Metadata::parse(bytes)?;
    let name = metadata.name();
    let mut functions = E::functions().iter().filter(|function| function.kind == kind);
    let function = if kind == FunctionKind::FederationDriver {
        let driver = functions
            .next()
            .ok_or_else(|| Error::new("no federation driver registered"))?;
        if functions.next().is_some() {
            return Err(Error::new("multiple federation drivers registered"));
        }
        driver
    } else {
        functions.find(|function| function.name == name).ok_or_else(|| {
            let kind = if kind == FunctionKind::Scalar {
                "scalar"
            } else {
                "table"
            };
            Error::new(format!("no {kind} function named {name:?}"))
        })?
    };
    Ok((function, metadata))
}

pub struct Planner<E> {
    /// Until `describe`
    metadata: RefCell<Vec<u8>>,
    call: Call<Vec<u8>>,
    kind: FunctionKind,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension> Planner<E> {
    fn create(metadata: Vec<u8>, kind: FunctionKind) -> Self {
        Self {
            metadata: RefCell::new(metadata),
            call: Call::default(),
            kind,
            extension: PhantomData,
        }
    }

    fn start(&self) -> Described {
        described(self.call.start(|| {
            let (function, metadata) = metadata::<E>(self.metadata.take(), self.kind)?;
            Ok(Box::pin(async move {
                Ok((function.describe_call)(metadata).await?.encode())
            }))
        }))
    }

    fn resume(&self) -> Described {
        described(self.call.resume())
    }
}

fn described(progress: Progress<Vec<u8>>) -> Described {
    match progress {
        Progress::Done(description) => Described::Done(description),
        Progress::Waiting(waits) => Described::Waiting(waits),
        Progress::Failed(message) => Described::Failed(message),
    }
}

pub struct Executor<E> {
    /// Until `run`
    metadata: RefCell<Vec<u8>>,
    call: Call<()>,
    slot: Rc<Slot>,
    kind: FunctionKind,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension> Executor<E> {
    fn create(metadata: Vec<u8>, kind: FunctionKind) -> Self {
        Self {
            metadata: RefCell::new(metadata),
            call: Call::default(),
            slot: Rc::default(),
            kind,
            extension: PhantomData,
        }
    }

    fn start(&self) -> RunResult {
        self.result(self.call.start(|| {
            let (function, metadata) = metadata::<E>(self.metadata.take(), self.kind)?;
            Ok((function.run)(metadata, Scheduler::new(self.slot.clone())))
        }))
    }

    /// `run` goes on, after it waited or because its task is finished.
    fn resume(&self) -> RunResult {
        self.slot.finish_task();
        self.result(self.call.resume())
    }

    fn result(&self, progress: Progress<()>) -> RunResult {
        match progress {
            Progress::Done(()) => RunResult::Done,
            // Also if `run` waits for something else at the same time: it looks for that when the task is finished
            Progress::Waiting(waits) => match self.slot.take_task() {
                Some(task) => RunResult::Task(task),
                None => RunResult::Waiting(waits),
            },
            Progress::Failed(message) => RunResult::Failed(message),
        }
    }
}

macro_rules! export_kind {
    ($interface:ident, $kind:ident) => {
        impl<E: Extension> $interface::Guest for E {
            type Planner = Planner<E>;
            type Executor = Executor<E>;
        }

        impl<E: Extension> $interface::GuestPlanner for Planner<E> {
            fn new(metadata: Vec<u8>) -> Self {
                Self::create(metadata, FunctionKind::$kind)
            }

            fn describe(&self) -> Described {
                self.start()
            }

            fn describe_resume(&self) -> Described {
                self.resume()
            }
        }

        impl<E: Extension> $interface::GuestExecutor for Executor<E> {
            fn new(metadata: Vec<u8>) -> Self {
                Self::create(metadata, FunctionKind::$kind)
            }

            fn run(&self) -> RunResult {
                self.start()
            }

            fn run_resume(&self) -> RunResult {
                self.resume()
            }
        }
    };
}

export_kind!(scalar_function, Scalar);
export_kind!(table_function, Table);
export_kind!(federation_driver_function, FederationDriver);
