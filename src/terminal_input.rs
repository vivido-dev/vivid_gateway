//! Compatibility encoding at a terminating terminal-input hop.

// Rust guideline compliant 2026-10-07

use vivid_protocol::terminal_input::{Key, KeyPhase};

/// Keyboard encodings requested by the destination terminal.
#[derive(Clone, Copy, Debug, Default)]
pub struct KeyboardMode {
    /// Active Kitty keyboard flags.
    pub kitty: u8,
    /// Application cursor-key mode.
    pub application_cursor: bool,
}

/// Encode a normalized key transition for an application using a PTY.
///
/// Printable text without a shortcut modifier arrives separately as a text commit.
#[must_use]
pub fn legacy_key(key: &Key, mode: KeyboardMode) -> Vec<u8> {
    let phases = mode.kitty & 2 != 0;
    let enhanced = mode.kitty & (1 | 8) != 0 || phases;
    if key.phase == KeyPhase::Release && !phases {
        return Vec::new();
    }
    let modifiers = 1
        + (key.modifiers & 1)
        + ((key.modifiers & 2) << 1)
        + ((key.modifiers & 4) >> 1)
        + (key.modifiers & 0x38);
    let suffix = if phases {
        format!("{modifiers}:{}", key.phase as u8 + 1)
    } else {
        modifiers.to_string()
    };
    let plain = modifiers == 1 && !phases;
    let cursor = match key.logical.as_str() {
        "ArrowUp" => Some('A'),
        "ArrowDown" => Some('B'),
        "ArrowRight" => Some('C'),
        "ArrowLeft" => Some('D'),
        "End" => Some('F'),
        "Home" => Some('H'),
        _ => None,
    };
    if let Some(final_byte) = cursor {
        return if plain {
            let intro = if mode.application_cursor { 'O' } else { '[' };
            format!("\x1b{intro}{final_byte}").into_bytes()
        } else {
            format!("\x1b[1;{suffix}{final_byte}").into_bytes()
        };
    }
    let function = key
        .logical
        .strip_prefix('F')
        .and_then(|number| number.parse::<usize>().ok());
    if let Some(number @ 1..=4) = function {
        let final_byte = char::from(b"PQRS"[number - 1]);
        return if plain {
            format!("\x1bO{final_byte}").into_bytes()
        } else {
            format!("\x1b[1;{suffix}{final_byte}").into_bytes()
        };
    }
    let tilde = match key.logical.as_str() {
        "Insert" => Some(2),
        "Delete" => Some(3),
        "PageUp" => Some(5),
        "PageDown" => Some(6),
        _ => match function {
            Some(number @ 5..=12) => Some([15, 17, 18, 19, 20, 21, 23, 24][number - 5]),
            _ => None,
        },
    };
    if let Some(code) = tilde {
        return if plain {
            format!("\x1b[{code}~").into_bytes()
        } else {
            format!("\x1b[{code};{suffix}~").into_bytes()
        };
    }
    let special = match key.logical.as_str() {
        "Escape" => Some(27),
        "Enter" => Some(13),
        "Tab" => Some(9),
        "Backspace" => Some(127),
        "CapsLock" => Some(57358),
        "ScrollLock" => Some(57359),
        "NumLock" => Some(57360),
        "PrintScreen" => Some(57361),
        "Pause" => Some(57362),
        "ContextMenu" => Some(57363),
        "Shift" => Some(modifier_code(key, 57441)),
        "Control" => Some(modifier_code(key, 57442)),
        "Alt" => Some(modifier_code(key, 57443)),
        "Meta" => Some(modifier_code(key, 57444)),
        "AltGraph" => Some(57453),
        _ => match function {
            Some(number @ 13..=35) => Some(57363 + u32::try_from(number).unwrap_or_default()),
            _ => None,
        },
    };
    let shortcut = key.modifiers & 0x0e != 0;
    let scalar = single_scalar(&key.logical);
    if enhanced && let Some(code) = special.or_else(|| scalar.map(u32::from)) {
        // Printable text is emitted by the commit record. CSI-u carries physical transitions
        // without an associated-text field when the application requests them.
        if special.is_some() || shortcut || mode.kitty & 8 != 0 || key.phase == KeyPhase::Release {
            return format!("\x1b[{code};{suffix}u").into_bytes();
        }
    }
    if let Some(byte @ 0..=127) = special {
        if byte == 9 && key.modifiers & 1 != 0 {
            return b"\x1b[Z".to_vec();
        }
        let mut bytes = Vec::new();
        if key.modifiers & 4 != 0 {
            bytes.push(0x1b);
        }
        bytes.push(u8::try_from(byte).unwrap_or_default());
        return bytes;
    }
    // Ctrl chords carry no printable commit. Match the terminal's control-byte range.
    if let Some(byte) = control_byte(key) {
        if key.modifiers & 4 != 0 {
            return vec![0x1b, byte];
        }
        return vec![byte];
    }
    Vec::new()
}

/// Return the single ASCII byte used for a configured terminal chord.
#[must_use]
pub fn control_byte(key: &Key) -> Option<u8> {
    if key.modifiers & 2 == 0 {
        return None;
    }
    let value = u8::try_from(u32::from(single_scalar(&key.logical)?)).ok()?;
    match value.to_ascii_uppercase() {
        b'@'..=b'_' => Some(value.to_ascii_uppercase() & 0x1f),
        b' ' => Some(0),
        b'?' => Some(127),
        _ => None,
    }
}

fn modifier_code(key: &Key, left: u32) -> u32 {
    if key.location == vivid_protocol::terminal_input::KeyLocation::Right {
        left + 6
    } else {
        left
    }
}

fn single_scalar(text: &str) -> Option<char> {
    let mut chars = text.chars();
    let scalar = chars.next()?;
    chars.next().is_none().then_some(scalar)
}

/// Encode a complete paste according to the destination terminal's requested mode.
#[must_use]
pub fn legacy_paste(text: &str, bracketed: bool) -> Vec<u8> {
    if bracketed {
        let mut bytes = Vec::with_capacity(text.len() + 12);
        bytes.extend_from_slice(b"\x1b[200~");
        bytes.extend(text.bytes().filter(|byte| *byte != 0x1b));
        bytes.extend_from_slice(b"\x1b[201~");
        bytes
    } else {
        text.replace('\n', "\r").into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vivid_protocol::terminal_input::KeyLocation;

    #[test]
    fn fallback_keeps_legacy_cursor_keys_and_requested_release_reports() {
        let mut key = Key {
            usage: 0x50,
            logical: "ArrowLeft".into(),
            location: KeyLocation::Standard,
            modifiers: 0,
            phase: KeyPhase::Press,
        };
        let mode = KeyboardMode {
            application_cursor: true,
            ..KeyboardMode::default()
        };
        assert_eq!(legacy_key(&key, mode), b"\x1bOD");
        key.logical = "F12".into();
        key.usage = 0x45;
        key.phase = KeyPhase::Release;
        assert!(legacy_key(&key, mode).is_empty());
        assert_eq!(
            legacy_key(&key, KeyboardMode { kitty: 31, ..mode }),
            b"\x1b[24;1:3~"
        );
    }

    #[test]
    fn paste_cannot_embed_a_second_bracket_pair() {
        assert_eq!(
            legacy_paste("é\x1b[201~漢", true),
            "\x1b[200~é[201~漢\x1b[201~".as_bytes()
        );
        assert_eq!(legacy_paste("é\n漢", false), "é\r漢".as_bytes());
    }
}
