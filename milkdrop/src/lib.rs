//! Draws MilkDrop presets with [projectM](https://github.com/projectM-visualizer/projectm),
//! without a window.

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

#[cfg_attr(target_os = "macos", path = "context_mac.rs")]
mod context;
mod end;

use std::ffi::{CString, c_char, c_void};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::{NonNull, null_mut};
use std::time::Duration;

use anyhow::{Context as _, Result};

use context::Context;
pub use end::end;

type Instance = *mut c_void;
type Failed = unsafe extern "C" fn(*const c_char, *const c_char, *mut c_void);

const STEREO: i32 = 2;

const GL_BGRA: u32 = 0x80E1;
const GL_UNSIGNED_BYTE: u32 = 0x1401;
const GL_RGBA8: u32 = 0x8058;
const GL_FRAMEBUFFER: u32 = 0x8D40;
const GL_RENDERBUFFER: u32 = 0x8D41;
const GL_COLOR_ATTACHMENT0: u32 = 0x8CE0;

unsafe extern "C" {
    fn projectm_create() -> Instance;
    fn projectm_destroy(instance: Instance);
    fn projectm_set_window_size(instance: Instance, width: usize, height: usize);
    fn projectm_set_mesh_size(instance: Instance, width: usize, height: usize);
    fn projectm_set_fps(instance: Instance, rate: i32);
    fn projectm_set_preset_locked(instance: Instance, is_locked: bool);
    fn projectm_set_soft_cut_duration(instance: Instance, seconds: f64);
    fn projectm_set_texture_search_paths(
        instance: Instance,
        folders: *const *const c_char,
        count: usize,
    );
    fn projectm_set_preset_switch_failed_event_callback(
        instance: Instance,
        failed: Option<Failed>,
        data: *mut c_void,
    );
    fn projectm_load_preset_data(instance: Instance, preset: *const c_char, is_smooth: bool);
    fn projectm_pcm_add_float(instance: Instance, samples: *const f32, frames: u32, channels: i32);
    fn projectm_opengl_render_frame(instance: Instance);

    fn glGenFramebuffers(count: i32, names: *mut u32);
    fn glDeleteFramebuffers(count: i32, names: *const u32);
    fn glBindFramebuffer(target: u32, name: u32);
    fn glGenRenderbuffers(count: i32, names: *mut u32);
    fn glDeleteRenderbuffers(count: i32, names: *const u32);
    fn glBindRenderbuffer(target: u32, name: u32);
    fn glRenderbufferStorage(target: u32, format: u32, width: i32, height: i32);
    fn glFramebufferRenderbuffer(target: u32, place: u32, kind: u32, name: u32);
    fn glReadPixels(
        x: i32,
        y: i32,
        width: i32,
        height: i32,
        format: u32,
        kind: u32,
        pixels: *mut c_void,
    );
}

/// How long one preset takes to become the next.
pub const BLEND: Duration = Duration::from_secs(3);
/// How many pictures presets expect in a second.
const RATE: i32 = 60;

/// projectM tells this way that it cannot load a preset.
unsafe extern "C" fn failed(_: *const c_char, _: *const c_char, has_failed: *mut c_void) {
    // SAFETY: `show` passes this, and waits until it is done.
    unsafe { *has_failed.cast::<bool>() = true };
}

/// Draws presets that move with the sound.
pub struct Milkdrop {
    instance: Instance,
    framebuffer: u32,
    picture: u32,
    size: (u16, u16),
    context: Context,
}

// SAFETY: every method enters the context and leaves it again, and projectM has nothing else that
// belongs to a thread.
unsafe impl Send for Milkdrop {}

impl Milkdrop {
    /// Presets take their images from the folder `textures`, also later.
    pub fn new(textures: &Path) -> Result<Self> {
        let folder = CString::new(textures.as_os_str().as_bytes())?;
        let context = Context::new()?;
        let entered = context.enter()?;
        // SAFETY: the context is there.
        let instance = NonNull::new(unsafe { projectm_create() });
        let instance = instance.context("projectM does not start")?.as_ptr();
        let (mut framebuffer, mut picture) = (0, 0);
        // SAFETY: the context is there, there is place for one name each, and projectM copies the
        // path.
        unsafe {
            glGenFramebuffers(1, &raw mut framebuffer);
            glGenRenderbuffers(1, &raw mut picture);
            projectm_set_mesh_size(instance, 48, 36);
            projectm_set_fps(instance, RATE);
            // The program decides when the next preset comes.
            projectm_set_preset_locked(instance, true);
            projectm_set_soft_cut_duration(instance, BLEND.as_secs_f64());
            projectm_set_texture_search_paths(instance, &folder.as_ptr(), 1);
        }
        drop(entered);
        Ok(Self {
            instance,
            framebuffer,
            picture,
            size: (0, 0),
            context,
        })
    }

    /// Changes how large the pictures are.
    pub fn resize(&mut self, width: u16, height: u16) -> Result<()> {
        let _entered = self.context.enter()?;
        self.size = (width, height);
        // SAFETY: the context and both buffers are there as long as this is.
        unsafe {
            glBindRenderbuffer(GL_RENDERBUFFER, self.picture);
            glRenderbufferStorage(GL_RENDERBUFFER, GL_RGBA8, width.into(), height.into());
            glBindFramebuffer(GL_FRAMEBUFFER, self.framebuffer);
            glFramebufferRenderbuffer(
                GL_FRAMEBUFFER,
                GL_COLOR_ATTACHMENT0,
                GL_RENDERBUFFER,
                self.picture,
            );
            projectm_set_window_size(self.instance, width.into(), height.into());
        }
        Ok(())
    }

    /// Goes to a preset, the text of a `.milk` file. Returns whether it works here.
    pub fn show(&mut self, preset: &[u8], is_smooth: bool) -> Result<bool> {
        let preset = CString::new(preset)?;
        let _entered = self.context.enter()?;
        let mut has_failed = false;
        // SAFETY: projectM reads the text and calls `failed` only before it returns from this.
        unsafe {
            let data = (&raw mut has_failed).cast();
            projectm_set_preset_switch_failed_event_callback(self.instance, Some(failed), data);
            projectm_load_preset_data(self.instance, preset.as_ptr(), is_smooth);
            projectm_set_preset_switch_failed_event_callback(self.instance, None, null_mut());
        }
        Ok(!has_failed)
    }

    /// Listens to the next sound: samples from -1 to 1, for the left and the right ear.
    pub fn hear(&mut self, frames: &[[f32; 2]]) {
        let count = u32::try_from(frames.len()).unwrap_or(u32::MAX);
        // SAFETY: projectM copies this many frames of two samples.
        unsafe { projectm_pcm_add_float(self.instance, frames.as_ptr().cast(), count, STEREO) };
    }

    /// Draws a picture. Its rows go from the top to the bottom, and each pixel is blue, green,
    /// red and 255.
    pub fn draw(&mut self) -> Result<Vec<u8>> {
        let _entered = self.context.enter()?;
        let (width, height) = self.size;
        let row = usize::from(width) * 4;
        let mut pixels = vec![0; row * usize::from(height)];
        // SAFETY: there is place for all pixels, whose rows have no gaps, because they are
        // multiples of 4 bytes.
        unsafe {
            glBindFramebuffer(GL_FRAMEBUFFER, self.framebuffer);
            projectm_opengl_render_frame(self.instance);
            glBindFramebuffer(GL_FRAMEBUFFER, self.framebuffer);
            glReadPixels(
                0,
                0,
                width.into(),
                height.into(),
                GL_BGRA,
                GL_UNSIGNED_BYTE,
                pixels.as_mut_ptr().cast(),
            );
        }
        // OpenGL starts at the bottom.
        let rows = pixels.chunks_exact(row.max(1)).rev();
        let mut picture = rows.collect::<Vec<_>>().concat();
        for pixel in picture.as_chunks_mut::<4>().0 {
            pixel[3] = u8::MAX;
        }
        Ok(picture)
    }
}

impl Drop for Milkdrop {
    fn drop(&mut self) {
        let Ok(_entered) = self.context.enter() else {
            return;
        };
        // SAFETY: nothing uses them after this.
        unsafe {
            projectm_destroy(self.instance);
            glDeleteFramebuffers(1, &raw const self.framebuffer);
            glDeleteRenderbuffers(1, &raw const self.picture);
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    /// A preset with these shaders, which draws nothing else.
    fn preset(code: &str, warp: &str, comp: &str) -> Vec<u8> {
        let shader = |name: &str, code: &str| {
            format!("{name}_1=`shader_body\n{name}_2=`{{\n{name}_3=`{code}\n{name}_4=`}}\n")
        };
        format!(
            "[preset00]\nMILKDROP_PRESET_VERSION=201\nPSVERSION_WARP=2\nPSVERSION_COMP=2\n\
             fDecay=1\nfWaveAlpha=0\nwarp=0\nzoom=1\nnVideoEchoOrientation=0\n\
             fVideoEchoAlpha=0\nmv_a=0\n{code}\n{}{}",
            shader("warp", warp),
            shader("comp", comp),
        )
        .into_bytes()
    }

    /// Fills the picture with a color from code.
    fn color(code: &str, color: &str) -> Vec<u8> {
        preset(code, "ret = 0;", &format!("ret = float3({color});"))
    }

    fn milkdrop(width: u16, height: u16) -> Milkdrop {
        let mut milkdrop = Milkdrop::new(Path::new("/")).unwrap();
        milkdrop.resize(width, height).unwrap();
        milkdrop
    }

    /// Whether every pixel is this blue, green and red.
    fn is_filled(picture: &[u8], color: [u8; 3]) -> bool {
        let is_near = |(a, b): (&u8, &u8)| a.abs_diff(*b) < 3;
        let mut pixels = picture.chunks(4);
        pixels.all(|pixel| pixel.iter().zip(&color).all(is_near) && pixel[3] == 255)
    }

    #[test]
    fn pictures_go_from_the_top_to_the_bottom() {
        let mut milkdrop = milkdrop(6, 32);
        assert!(milkdrop.show(&color("", "1, 0.5, uv.y"), false).unwrap());
        let picture = milkdrop.draw().unwrap();
        assert_eq!(picture.len(), 6 * 32 * 4);
        for (y, row) in picture.chunks(6 * 4).enumerate() {
            let blue = row[0];
            assert!(blue.abs_diff(y as u8 * 8 + 4) < 6, "{y}: {blue}");
            assert!(is_filled(row, [blue, 128, 255]), "{y}: {row:?}");
        }
    }

    #[test]
    fn a_picture_begins_with_the_last_one() {
        let mut milkdrop = milkdrop(64, 48);
        // It draws only once, and then what was there.
        let warp = "ret = tex2D(sampler_main, uv).xyz; if (frame < 3) ret = float3(1, 0.5, 0);";
        let kept = preset("", warp, "ret = tex2D(sampler_main, uv).xyz;");
        assert!(milkdrop.show(&kept, false).unwrap());
        for _ in 0..6 {
            milkdrop.draw().unwrap();
        }
        for (width, height) in [(64, 48), (128, 96), (32, 100)] {
            milkdrop.resize(width, height).unwrap();
            let picture = milkdrop.draw().unwrap();
            assert_eq!(picture.len(), usize::from(width) * usize::from(height) * 4);
            assert!(is_filled(&picture, [0, 127, 255]), "{width} {height}");
        }
    }

    #[test]
    fn a_wrong_number_is_zero() {
        let mut milkdrop = milkdrop(16, 16);
        let code = "per_frame_1=q1 = pow(-8, 0.5) + 0.5;";
        assert!(milkdrop.show(&color(code, "q1, q1, q1"), false).unwrap());
        assert!(is_filled(&milkdrop.draw().unwrap(), [127; 3]));
    }

    #[test]
    fn presets_hear_both_ears() {
        // One line for each ear.
        let code = "nWaveMode=7\nbAdditiveWaves=0\nfWaveScale=1\nwave_r=1\nwave_g=1\nwave_b=1\n\
                    wave_x=0.5\nwave_y=0.5\nper_frame_1=wave_a = 1;";
        let lines = preset(code, "ret = 0;", "ret = tex2D(sampler_main, uv).xyz;");
        let pictures = [[0., 0.], [0., 0.], [1., 0.], [0., 1.]].map(|ears| {
            let mut milkdrop = milkdrop(64, 64);
            assert!(milkdrop.show(&lines, false).unwrap());
            let sound = |index: u16| ears.map(|loud: f32| loud * (f32::from(index) * 0.05).sin());
            milkdrop.hear(&(0..1024).map(sound).collect::<Vec<_>>());
            milkdrop.draw().unwrap()
        });
        assert!(!is_filled(&pictures[0], [0; 3]));
        assert!(pictures[0] == pictures[1]);
        assert!(pictures[0] != pictures[2] && pictures[0] != pictures[3]);
        assert!(pictures[2] != pictures[3]);
    }

    #[test]
    fn a_preset_comes_at_once_or_slowly() {
        let mut milkdrop = milkdrop(16, 16);
        let (white, black) = (color("", "1, 1, 1"), color("", "0, 0, 0"));
        for is_smooth in [false, true] {
            assert!(milkdrop.show(&white, false).unwrap());
            assert!(is_filled(&milkdrop.draw().unwrap(), [255; 3]));
            assert!(milkdrop.show(&black, is_smooth).unwrap());
            let is_black = is_filled(&milkdrop.draw().unwrap(), [0; 3]);
            assert_eq!(is_black, !is_smooth);
        }
    }

    #[test]
    fn broken_presets_change_nothing() {
        let mut milkdrop = milkdrop(16, 16);
        assert!(milkdrop.show(&color("", "1, 1, 1"), false).unwrap());
        assert!(!milkdrop.show(b"", false).unwrap());
        assert!(milkdrop.show(b"[preset00]\0", false).is_err());
        assert!(is_filled(&milkdrop.draw().unwrap(), [255; 3]));
    }

    #[test]
    fn it_works_in_any_thread() {
        let mut milkdrop = milkdrop(16, 16);
        let white = color("", "1, 1, 1");
        std::thread::scope(|scope| {
            let thread = scope.spawn(|| {
                assert!(milkdrop.show(&white, false).unwrap());
                milkdrop.draw().unwrap()
            });
            assert!(is_filled(&thread.join().unwrap(), [255; 3]));
        });
        assert!(is_filled(&milkdrop.draw().unwrap(), [255; 3]));
    }

    /// On a Mac, two threads can have the same context.
    #[test]
    #[cfg(not(target_os = "macos"))]
    fn it_works_in_one_thread_at_a_time() {
        let milkdrop = std::mem::ManuallyDrop::new(milkdrop(16, 16));
        // SAFETY: only this one is dropped.
        let mut other = unsafe { std::ptr::read(&raw const *milkdrop) };
        let _entered = milkdrop.context.enter().unwrap();
        std::thread::spawn(move || {
            let error = other.draw().unwrap_err().to_string();
            assert_eq!(error, "The graphics cannot draw without a window");
            // It cannot end either, and leaves everything as it is.
        })
        .join()
        .unwrap();
    }
}
