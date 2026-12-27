//! A place for OpenGL to draw without a window, on a Mac.

use std::ffi::c_void;
use std::marker::PhantomData;
use std::ptr::{NonNull, null_mut};
use std::sync::RwLockReadGuard;

use anyhow::{Context as _, Result};

use crate::end::before_the_end;

type Handle = *mut c_void;

const CGL_PROFILE: i32 = 99;
const CGL_OPENGL_4_1: i32 = 0x4100;
const CGL_NONE: i32 = 0;

unsafe extern "C" {
    fn CGLChoosePixelFormat(attributes: *const i32, format: *mut Handle, count: *mut i32) -> i32;
    fn CGLDestroyPixelFormat(format: Handle) -> i32;
    fn CGLCreateContext(format: Handle, shared: Handle, context: *mut Handle) -> i32;
    fn CGLDestroyContext(context: Handle) -> i32;
    fn CGLSetCurrentContext(context: Handle) -> i32;
}

/// Belongs to no thread, except while someone holds what [`Context::enter`] returned.
pub struct Context(Handle);

// SAFETY: a context works in any thread, but only in one at a time.
unsafe impl Send for Context {}

/// Sends the calls of OpenGL in this thread to a context until it is dropped.
pub struct Entered<'a> {
    _context: PhantomData<&'a Context>,
    _end_waits: RwLockReadGuard<'static, bool>,
}

impl Context {
    pub fn new() -> Result<Self> {
        let _end_waits = before_the_end()?;
        Self::with(CGL_OPENGL_4_1).context("There is no OpenGL 4.1")
    }

    fn with(version: i32) -> Option<Self> {
        let wanted = [CGL_PROFILE, version, CGL_NONE];
        let (mut format, mut count, mut context) = (null_mut(), 0, null_mut());
        // SAFETY: the list ends with CGL_NONE, and there is place for one format and one context.
        // Without a format there is no context, and the format is not needed after that.
        unsafe {
            CGLChoosePixelFormat(wanted.as_ptr(), &raw mut format, &raw mut count);
            CGLCreateContext(format, null_mut(), &raw mut context);
            CGLDestroyPixelFormat(format);
        }
        Some(Self(NonNull::new(context)?.as_ptr()))
    }

    /// Fails when the graphics cannot draw without a window.
    pub fn enter(&self) -> Result<Entered<'_>> {
        let end_waits = before_the_end()?;
        // SAFETY: the context is there as long as this is.
        let error = unsafe { CGLSetCurrentContext(self.0) };
        (error == 0)
            .then(|| Entered {
                _context: PhantomData,
                _end_waits: end_waits,
            })
            .context("The graphics cannot draw without a window")
    }
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        // SAFETY: this leaves the context for other threads.
        unsafe { CGLSetCurrentContext(null_mut()) };
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        let Ok(_end_waits) = before_the_end() else {
            return;
        };
        // SAFETY: nothing uses the context after this, and it is in no thread.
        unsafe { CGLDestroyContext(self.0) };
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    unsafe extern "C" {
        fn CGLGetCurrentContext() -> Handle;
    }

    #[test]
    fn a_thread_leaves_the_context() {
        // SAFETY: it can always be called.
        let current = || unsafe { CGLGetCurrentContext() };
        let context = Context::new().unwrap();
        assert_eq!(current(), null_mut());
        let entered = context.enter().unwrap();
        assert_eq!(current(), context.0);
        drop(entered);
        assert_eq!(current(), null_mut());
    }

    #[test]
    fn graphics_that_are_not_there_do_not_work() {
        assert!(Context::with(1).is_none());
    }
}
