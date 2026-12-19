//! Dynamic internationalization (i18n) and diagnostic localization engine powered by [`mooni18n`].
//!
//! This module preserves the full public API of `moonclient::i18n` while delegating bundle
//! storage, BCP-47 fallback chains, Unicode BiDi isolation suppression, and multi-tier locale
//! resolution to [`mooni18n`]'s shared global registry.
//!
//! Core `moonclient` FTL resources (`en-US` and `ru-RU`) are registered lazily once upon first
//! access via [`register_resource`], [`set_global_locale`], [`translate`], or [`crate::tr!`].
//!
//! ### Multi-Tier Locale Resolution Hierarchy
//!
//! ```text
//! 1. Synchronous Thread-Local Scope (mooni18n::with_thread_locale)
//!                    │
//!                    ▼ (if absent)
//! 2. Tokio Task-Local Context (TASK_LOCALE)
//!                    │
//!                    ▼ (if absent or empty)
//! 3. Global Process Override (set_global_locale)
//!                    │
//!                    ▼ (if absent or empty)
//! 4. Host OS Regional Settings (sys-locale)
//!                    │
//!                    ▼ (if unsupported)
//! 5. Canonical Fallback Chain ("en")
//! ```
//!
//! ### Quick Example
//!
//! ```rust
//! use moonclient::{set_global_locale, tr};
//!
//! // 1. Format in default locale (en)
//! set_global_locale("en");
//! let msg_en = tr!("expect-invalid-base-url");
//! println!("English: {}", msg_en);
//!
//! // 2. Switch global locale to Russian
//! set_global_locale("ru");
//! let msg_ru = tr!("expect-invalid-base-url");
//! println!("Russian: {}", msg_ru);
//! ```

use std::sync::Once;

pub use mooni18n::{FluentArgs, TASK_LOCALE, fluent_args, normalize_language_code};

/// Guard ensuring embedded `moonclient` FTL resources are registered exactly once.
static INIT: Once = Once::new();

/// Registers the embedded `moonclient` core dictionaries (`en-US` and `ru-RU`) into [`mooni18n`]'s
/// global registry on first use.
#[inline]
fn ensure_initialized() {
    INIT.call_once(|| {
        mooni18n::register_resource("en-US", include_str!("../locales/en-US/main.ftl"));
        mooni18n::register_resource("ru-RU", include_str!("../locales/ru-RU/main.ftl"));
    });
}

/// Registers an external FTL resource bundle from a dependent downstream crate.
///
/// Delegates to [`mooni18n::register_resource`] after ensuring `moonclient`'s embedded
/// core dictionaries are loaded first so downstream overrides take precedence cleanly.
///
/// # Arguments
///
/// * `lang` (`&`[`str`]) — BCP-47 language identifier tag (e.g. `"en"`, `"ru"`, `"ja-JP"`).
/// * `source` (`&'static` [`str`]) — Static source string containing Project Fluent dictionary definitions.
///
/// # Example
///
/// ```rust
/// use moonclient::{register_resource, set_global_locale, tr};
///
/// register_resource("en", "welcome-msg = Welcome to our service, {$name}!");
/// register_resource("ru", "welcome-msg = Добро пожаловать, {$name}!");
///
/// set_global_locale("ru");
/// let greeting = tr!("welcome-msg", "name" => "Dina");
/// assert_eq!(greeting, "Добро пожаловать, Dina!");
/// ```
pub fn register_resource(lang: &str, source: &'static str) {
    ensure_initialized();
    mooni18n::register_resource(lang, source);
}

/// Sets the process-wide global default locale override.
///
/// Delegates to [`mooni18n::set_global_locale`].
///
/// # Arguments
///
/// * `locale` (`&`[`str`]) — Target language code (e.g. `"en"`, `"ru"`).
///
/// # Example
///
/// ```rust
/// use moonclient::set_global_locale;
///
/// set_global_locale("ru");
/// println!("Global locale switched to Russian");
/// ```
pub fn set_global_locale(locale: &str) {
    ensure_initialized();
    mooni18n::set_global_locale(locale);
}

/// Translates and formats a localized message by its dictionary key.
///
/// Ensures `moonclient`'s embedded dictionaries are registered, then delegates lookup and
/// interpolation to [`mooni18n::translate`].
///
/// # Arguments
///
/// * `key` (`&`[`str`]) — Unique message identifier defined in FTL dictionaries.
/// * `args` ([`Option`]`<&`[`FluentArgs`]`>`) — Optional collection of named interpolation arguments.
///
/// # Returns
///
/// Formatted, localized [`String`] ready for logging or display.
///
/// # Example
///
/// ```rust
/// use moonclient::i18n::translate;
///
/// let message = translate("expect-invalid-base-url", None);
/// println!("Resolved message: {}", message);
/// ```
pub fn translate(key: &str, args: Option<&FluentArgs>) -> String {
    ensure_initialized();
    mooni18n::translate(key, args)
}

/// Primary declarative macro for translating and interpolating localized messages.
///
/// Redirects through [`translate`] so downstream crates using `moonclient::tr!` require no
/// direct dependency on `mooni18n`.
///
/// # Syntax
///
/// * `tr!("key")` — Static key lookup without arguments.
/// * `tr!("key", "param1" => val1, "param2" => val2)` — Interpolated message with dynamic named parameters.
///
/// # Examples
///
/// ### Static Key Translation
/// ```rust
/// use moonclient::tr;
///
/// let err_msg = tr!("expect-invalid-base-url");
/// println!("Static message: {}", err_msg);
/// ```
///
/// ### Dynamic Named Argument Interpolation
/// ```rust
/// use moonclient::tr;
///
/// let error_detail = "Connection timed out";
/// let count = 3_u32;
///
/// let log_entry = tr!("err-network", "error" => error_detail, "retries" => count);
/// println!("Interpolated log entry: {}", log_entry);
/// ```
#[macro_export]
macro_rules! tr {
    ($key:expr) => {
        $crate::i18n::translate($key, ::core::option::Option::None)
    };
    ($key:expr, $($name:expr => $val:expr),+ $(,)?) => {{
        let mut args = $crate::i18n::FluentArgs::new();
        $( args.set($name, $val.to_string()); )+
        $crate::i18n::translate($key, ::core::option::Option::Some(&args))
    }};
}
