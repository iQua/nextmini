fn main() {
    // Let tests and binaries find libpython without extra environment variables.
    pyo3_build_config::add_libpython_rpath_link_args();

    #[cfg(target_os = "macos")]
    {
        // Manual cargo builds on macOS still need dynamic lookup for the extension module.
        pyo3_build_config::add_extension_module_link_args();
        // Standalone CPython builds can report an empty framework prefix.
        if pyo3_build_config::get()
            .python_framework_prefix()
            .is_some_and(|prefix| !prefix.is_empty())
        {
            pyo3_build_config::add_python_framework_link_args();
        }
    }
}
