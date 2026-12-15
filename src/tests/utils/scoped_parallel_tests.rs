// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Regression tests for source admission after a processing stop signal.

use qubit_atomic::Atomic;

use crate::utils::run_scoped_parallel;

#[test]
fn test_scoped_processing_does_not_pull_next_source_item_after_stop() {
    let pulls = Atomic::<usize>::new(0);
    let stopped = Atomic::new(false);
    let source = std::iter::from_fn(|| {
        pulls.relaxed().fetch_inc();
        Some(1)
    });

    run_scoped_parallel(
        source,
        3,
        1,
        || {
            stopped.store(true);
            1
        },
        || stopped.load(),
        |_, _| {},
    );

    assert_eq!(
        pulls.load_relaxed(),
        1,
        "the source should not be pulled again after processing stops"
    );
}
