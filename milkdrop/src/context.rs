//! A place for OpenGL to draw without a window.

use std::ffi::c_void;
use std::ptr::{NonNull, null_mut};
use std::sync::RwLockReadGuard;

use anyhow::{Context as _, Result};

use crate::end::before_the_end;

type Handle = *mut c_void;

const EGL_SURFACE_TYPE: i32 = 0x3033;
const EGL_NONE: i32 = 0x3038;
const EGL_RENDERABLE_TYPE: i32 = 0x3040;
const EGL_OPENGL_BIT: i32 = 0x0008;
const EGL_OPENGL_API: u32 = 0x30A2;
const EGL_PLATFORM_SURFACELESS_MESA: u32 = 0x31DD;
const EGL_CONTEXT_MAJOR_VERSION: i32 = 0x3098;
const EGL_CONTEXT_MINOR_VERSION: i32 = 0x30FB;

unsafe extern "C" {
    fn eglGetDisplay(native: Handle) -> Handle;
    fn eglGetPlatformDisplay(platform: u32, native: Handle, attributes: *const isize) -> Handle;
    fn eglInitialize(display: Handle, major: *mut i32, minor: *mut i32) -> u32;
    fn eglBindAPI(api: u32) -> u32;
    fn eglChooseConfig(
        display: Handle,
        attributes: *const i32,
        configs: *mut Handle,
        size: i32,
        count: *mut i32,
    ) -> u32;
    fn eglCreateContext(
        display: Handle,
        config: Handle,
        shared: Handle,
        attributes: *const i32,
    ) -> Handle;
    fn eglDestroyContext(display: Handle, context: Handle) -> u32;
    fn eglMakeCurrent(display: Handle, draw: Handle, read: Handle, context: Handle) -> u32;
}

/// Belongs to no thread, except while someone holds what [`Context::enter`] returned.
pub struct Context {
    display: Handle,
    context: Handle,
}

// SAFETY: EGL allows a context in any thread, but only in one at a time.
unsafe impl Send for Context {}

/// Sends the calls of OpenGL in this thread to a context until it is dropped.
pub struct Entered<'a> {
    context: &'a Context,
    _end_waits: RwLockReadGuard<'static, bool>,
}

impl Context {
    /// Uses the graphics of the desktop, and otherwise the first ones that work.
    pub fn new() -> Result<Self> {
        let _end_waits = before_the_end()?;
        // SAFETY: both calls allow these arguments, and return null when they fail.
        let displays = unsafe {
            [
                eglGetDisplay(null_mut()),
                eglGetPlatformDisplay(EGL_PLATFORM_SURFACELESS_MESA, null_mut(), null_mut()),
            ]
        };
        displays
            .into_iter()
            .find_map(Self::on)
            .context("There is no OpenGL 3.3")
    }

    fn on(display: Handle) -> Option<Self> {
        let wanted = [
            // Any, because there is no surface.
            [EGL_SURFACE_TYPE, 0],
            [EGL_RENDERABLE_TYPE, EGL_OPENGL_BIT],
            [EGL_NONE, EGL_NONE],
        ];
        let version = [
            [EGL_CONTEXT_MAJOR_VERSION, 3],
            [EGL_CONTEXT_MINOR_VERSION, 3],
            [EGL_NONE, EGL_NONE],
        ];
        let (mut config, mut count) = (null_mut(), 0);
        // SAFETY: the lists end with EGL_NONE, and there is place for one config. EGL checks the
        // display and the config. When one step fails, so do the next ones.
        let context = unsafe {
            eglInitialize(display, null_mut(), null_mut());
            eglBindAPI(EGL_OPENGL_API);
            let wanted = wanted.as_ptr().cast();
            eglChooseConfig(display, wanted, &raw mut config, 1, &raw mut count);
            eglCreateContext(display, config, null_mut(), version.as_ptr().cast())
        };
        // The display stays open: it is the same for the whole program, and the window can use it.
        let context = NonNull::new(context)?.as_ptr();
        Some(Self { display, context })
    }

    /// Fails when the graphics cannot draw without a window.
    pub fn enter(&self) -> Result<Entered<'_>> {
        let end_waits = before_the_end()?;
        // SAFETY: both are open as long as this exists. No surface is allowed since EGL 1.5.
        let works =
            unsafe { eglMakeCurrent(self.display, null_mut(), null_mut(), self.context) != 0 };
        works
            .then(|| Entered {
                context: self,
                _end_waits: end_waits,
            })
            .context("The graphics cannot draw without a window")
    }
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        // SAFETY: the display is open. This leaves the context for other threads.
        unsafe { eglMakeCurrent(self.context.display, null_mut(), null_mut(), null_mut()) };
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        let Ok(_end_waits) = before_the_end() else {
            return;
        };
        // SAFETY: nothing uses the context after this, and it is in no thread.
        unsafe { eglDestroyContext(self.display, self.context) };
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    unsafe extern "C" {
        fn eglGetCurrentContext() -> Handle;
    }

    #[test]
    fn a_thread_leaves_the_context() {
        // SAFETY: it can always be called.
        let current = || unsafe { eglGetCurrentContext() };
        let context = Context::new().unwrap();
        assert_eq!(current(), null_mut());
        let entered = context.enter().unwrap();
        assert_eq!(current(), context.context);
        drop(entered);
        assert_eq!(current(), null_mut());
    }

    #[test]
    fn graphics_that_are_not_there_do_not_work() {
        assert!(Context::on(null_mut()).is_none());
    }
}
