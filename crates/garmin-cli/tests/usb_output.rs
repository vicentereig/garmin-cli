#![cfg(unix)]

use garmin_cli::{GarminError, Result};
use serde_json::{json, Value};
use std::process::Command;

// Exercise the CLI-private wrapper without exposing it through the library API.
#[path = "../src/watch/diagnostics.rs"]
mod diagnostics;

#[test]
fn buffered_usb_diagnostics_stay_off_stdout() {
    const CHILD: &str = "GARMIN_TEST_USB_OUTPUT_CHILD";
    const START: &str = "begin simulated CLI output\n";
    if std::env::var_os(CHILD).is_some() {
        // Only change process-wide descriptors in this isolated child. Exclude
        // libtest's preamble and exit before it writes a test summary.
        print!("{START}");
        simulate_usb_calls();
        std::process::exit(0);
    }

    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "buffered_usb_diagnostics_stay_off_stdout",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(out.stderr, b"discovery;error;panic;scan;");
    let stdout = std::str::from_utf8(&out.stdout).unwrap();
    let (_, output) = stdout.split_once(START).unwrap();
    let (serial, json) = output.split_once('\n').unwrap();
    assert_eq!(serial, "test-unit");
    let report: Value = serde_json::from_str(json).unwrap();
    assert_eq!(report, json!({"device":"test-unit","items":[]}));
}

fn simulate_usb_calls() {
    use std::ffi::{c_char, c_int, CStr};

    fn buffered(text: &CStr) {
        unsafe extern "C" {
            fn printf(format: *const c_char, ...) -> c_int;
        }
        // SAFETY: both strings are NUL-terminated. Deliberately omit a newline.
        assert!(unsafe { printf(c"%s".as_ptr(), text.as_ptr()) } > 0);
    }

    let device = diagnostics::run(|| {
        buffered(c"discovery;");
        Ok("test-unit")
    })
    .unwrap();
    println!("{device}");

    // Existing buffered output must flush to the original destination.
    buffered(c"{");
    let failed = diagnostics::run::<()>(|| {
        buffered(c"error;");
        Err(GarminError::Other("scan failed".into()))
    });
    assert!(matches!(failed, Err(GarminError::Other(_))));
    print!(r#""device":"{device}","#);

    std::panic::set_hook(Box::new(|_| {}));
    assert!(std::panic::catch_unwind(|| diagnostics::run::<()>(|| {
        buffered(c"panic;");
        panic!("simulated USB panic");
    }))
    .is_err());
    print!(r#""items":["#);
    diagnostics::run(|| {
        buffered(c"scan;");
        Ok(())
    })
    .unwrap();
    println!("]}}");
}

#[test]
#[ignore = "Requires one connected watch and GARMIN_TEST_USB_SERIAL"]
fn live_usb_discovery_and_json() {
    let serial = std::env::var("GARMIN_TEST_USB_SERIAL").unwrap();
    let cli = |args: &[&str]| {
        let home = tempfile::tempdir().unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_garmin"))
            .env_clear()
            .env("HOME", home.path())
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        out.stdout
    };
    let devices = cli(&["watch", "devices"]);
    assert!(devices == format!("{serial}\n").as_bytes());
    let output = cli(&["watch", "workouts", "list", "--device", &serial, "--json"]);
    let report: Value = serde_json::from_slice(&output).unwrap();
    assert!(report["inventory"]["device"] == serial);
    assert!(report["inventory"]["items"].is_array());
}
