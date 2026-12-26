//! Builds projectM, which is written in C++.

fn main() {
    println!("cargo::rerun-if-changed=CMakeLists.txt");
    println!("cargo::rerun-if-changed=../third_party/projectm");
    // Without optimizations it is too slow to test.
    let built = cmake::Config::new(".")
        .profile("Release")
        .build_target("projectM")
        .build();
    println!("cargo::rustc-link-search=native={}/build", built.display());
    println!("cargo::rustc-link-lib=static=projectM-4");
    let is_mac = std::env::var_os("CARGO_CFG_TARGET_OS").is_some_and(|system| system == "macos");
    let others: &[&str] = if is_mac {
        &["c++", "framework=OpenGL", "framework=CoreFoundation"]
    } else {
        &["stdc++", "GL", "EGL"]
    };
    for library in others {
        println!("cargo::rustc-link-lib={library}");
    }
}
