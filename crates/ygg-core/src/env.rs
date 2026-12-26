//! How messages name the environment variables of the `*_env` fields.

/// The longest text that is shown as the name of a variable.
const MAX_NAME: usize = 64;

/// A variable from the config, for a message about it. `field` is where its
/// name comes from.
///
/// Somebody can write the secret itself into the field. Many tokens have only
/// letters, digits and `_`, so they pass as a name. The name is shown only when
/// it is written like most names are: without small letters, and not too long.
pub fn variable(field: &str, name: &str) -> String {
    let named = (1..=MAX_NAME).contains(&name.len())
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    if named {
        format!("the environment variable {name} (from {field})")
    } else {
        format!(
            "the environment variable that {field} names (the field holds the name of a variable, never the secret itself)"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_shown_and_a_secret_is_not() {
        let shown = variable("forge.token_env", "YGG_TOKEN_2");
        assert_eq!(
            shown,
            "the environment variable YGG_TOKEN_2 (from forge.token_env)"
        );
        for secret in [
            ["ghp", &"aB3".repeat(12)].join("_"),
            "ab12".repeat(10),
            "A1".repeat(40),
            ["A", "B"].join("-"),
            "7".repeat(12),
            String::new(),
        ] {
            let text = variable("forge.token_env", &secret);
            assert!(text.contains("forge.token_env"), "{text}");
            assert!(secret.is_empty() || !text.contains(&secret), "{text}");
        }
    }
}
