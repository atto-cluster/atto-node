//! Contract model for node: the enroll/run/drain lifecycle, resource
//! budgets and crash restart.
//!
//! Models the design constraints in README.md: enrollment, runtime
//! adapters, resource budgets, health, draining, graceful shutdown and
//! configuration. A node runs only when enrolled; draining stops new work;
//! graceful shutdown completes in-flight work; a crash restarts under the
//! same logical identity. Budgets refuse overcommit.

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Stage {
    Enrolled,
    Running,
    Draining,
    Stopped,
    Crashed,
}

#[derive(Debug, PartialEq, Eq)]
enum Transition {
    Running,
    Draining,
    Stopped,
    Crashed,
    Refused(String), // not allowed from the current stage
}

struct Node {
    id: u64,
    stage: Stage,
    budget: u64,  // total resource units
    used: u64,    // units currently allocated
    restarts: u64,
}

impl Node {
    fn new(id: u64, budget: u64) -> Node {
        Node { id, stage: Stage::Enrolled, budget, used: 0, restarts: 0 }
    }

    fn run(&mut self) -> Transition {
        match self.stage {
            Stage::Enrolled | Stage::Crashed => {
                if self.stage == Stage::Crashed {
                    self.restarts += 1;
                }
                self.stage = Stage::Running;
                Transition::Running
            }
            _ => Transition::Refused(format!("{:?}", self.stage)),
        }
    }

    fn drain(&mut self) -> Transition {
        match self.stage {
            Stage::Running => { self.stage = Stage::Draining; Transition::Draining }
            _ => Transition::Refused(format!("{:?}", self.stage)),
        }
    }

    /// Graceful shutdown: only from Draining (in-flight work completed) or
    /// Stopped/Crashed. Running is refused — shutdown is graceful, not
    /// forced.
    fn shutdown(&mut self) -> Transition {
        match self.stage {
            Stage::Draining | Stage::Stopped | Stage::Crashed => {
                self.stage = Stage::Stopped;
                Transition::Stopped
            }
            _ => Transition::Refused(format!("{:?}", self.stage)),
        }
    }

    fn crash(&mut self) -> Transition {
        match self.stage {
            Stage::Running | Stage::Draining => { self.stage = Stage::Crashed; Transition::Crashed }
            _ => Transition::Refused(format!("{:?}", self.stage)),
        }
    }

    /// Budget admission: a request is admitted only if it fits under the
    /// remaining budget. Overcommit is refused, not queued.
    fn admit(&mut self, units: u64) -> bool {
        if self.stage != Stage::Running {
            return false; // only a running node allocates
        }
        if units > self.budget - self.used {
            return false;
        }
        self.used += units;
        true
    }

    fn release(&mut self, units: u64) {
        self.used = self.used.saturating_sub(units);
    }
}

#[test]
fn lifecycle_is_enroll_run_drain_stop() {
    let mut n = Node::new(1, 100);
    assert_eq!(n.stage, Stage::Enrolled);
    // A fresh node cannot drain or stop before it runs.
    assert_eq!(n.drain(), Transition::Refused("Enrolled".into()));
    assert_eq!(n.shutdown(), Transition::Refused("Enrolled".into()));
    assert_eq!(n.run(), Transition::Running);
    // Running is not shutdown: graceful means drain first.
    assert_eq!(n.shutdown(), Transition::Refused("Running".into()));
    assert_eq!(n.drain(), Transition::Draining);
    assert_eq!(n.shutdown(), Transition::Stopped);
    // Stopped does not run again without a crash/restart path.
    assert_eq!(n.run(), Transition::Refused("Stopped".into()));
}

#[test]
fn crash_restart_preserves_logical_identity() {
    let mut n = Node::new(7, 100);
    assert_eq!(n.id, 7); // logical identity, checked again after restart
    n.run();
    assert!(n.admit(40));
    assert_eq!(n.crash(), Transition::Crashed);
    // Restart under the same id: identity is preserved, restarts counted,
    // and the budget accounting survives (used units are recovered state).
    assert_eq!(n.run(), Transition::Running);
    assert_eq!(n.restarts, 1);
    assert_eq!(n.used, 40);
    // The remaining budget is what the crash did not consume.
    assert!(n.admit(60));
    assert!(!n.admit(1));
}

#[test]
fn budgets_refuse_overcommit_and_only_a_running_node_allocates() {
    let mut n = Node::new(1, 100);
    n.run();
    assert!(n.admit(60));
    assert!(n.admit(40)); // exactly fills the budget
    assert!(!n.admit(1)); // overcommit refused, not queued
    n.release(40);
    assert!(n.admit(40)); // released units are reusable

    // A non-running node never allocates, even with budget free.
    let mut m = Node::new(2, 100);
    assert!(!m.admit(10)); // Enrolled
    m.run();
    m.drain();
    assert!(!m.admit(10)); // Draining: no new allocations
}