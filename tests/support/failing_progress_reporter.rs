// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
use std::io;

use qubit_atomic::Atomic;

use qubit_progress::Event;
use qubit_progress::Reporter;
use qubit_progress::ReporterError;

/// Progress reporter that fails after a configured number of successful calls.
pub struct FailingReporter {
    successful_calls: usize,
    call_count: Atomic<usize>,
}

impl FailingReporter {
    /// Creates a reporter that fails after `successful_calls` reports.
    #[must_use]
    #[inline]
    pub const fn after_successes(successful_calls: usize) -> Self {
        Self {
            successful_calls,
            call_count: Atomic::<usize>::const_new(0),
        }
    }
}

impl Reporter for FailingReporter {
    /// Accepts the configured prefix, then returns a synthetic I/O error.
    fn report(&self, _event: &Event) -> Result<(), ReporterError> {
        let call_index = self.call_count.fetch_inc();
        if call_index < self.successful_calls {
            Ok(())
        } else {
            Err(ReporterError::new(io::Error::other(
                "synthetic progress report failure",
            )))
        }
    }
}
