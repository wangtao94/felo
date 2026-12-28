use felo::protocol::ErrorInfo;

use crate::render::TerminalView;

#[test]
fn error_code_escapes_terminal_controls() {
    // Provider errors have fixed codes, so the CLI cannot receive this code through a model.
    let mut out = Vec::new();
    let mut err = Vec::new();
    TerminalView::new(&mut out, &mut err, false)
        .error(&ErrorInfo {
            code: "broken\x1b[2K".into(),
            message: "failed".into(),
            recoverable: false,
            params: Default::default(),
        })
        .unwrap();
    assert!(out.is_empty());
    assert_eq!(
        String::from_utf8(err).unwrap(),
        "[broken\\u{1b}[2K] failed\n"
    );
}
