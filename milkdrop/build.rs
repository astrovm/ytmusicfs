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
    println!("cargo::rustc-link-lib=stdc++");
    println!("cargo::rustc-link-lib=GL");
    println!("cargo::rustc-link-lib=EGL");
}
