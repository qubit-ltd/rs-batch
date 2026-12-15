// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Atomic synchronization aliases used by production state and Loom tests.

#[cfg(not(loom))]
pub(crate) use qubit_atomic::atomic::primitive::AtomicBool;
pub(crate) use qubit_atomic::atomic::primitive::AtomicU64;
#[cfg(not(loom))]
pub(crate) use qubit_atomic::atomic::primitive::AtomicUsize;

#[cfg(loom)]
pub(crate) use qubit_atomic_loom::LoomAtomicBool as AtomicBool;
#[cfg(loom)]
pub(crate) use qubit_atomic_loom::LoomAtomicUsize as AtomicUsize;
