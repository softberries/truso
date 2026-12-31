//! What may be published of a text: no path under a home directory, no
//! database URL and no server address. Result files, the failure log and the
//! report all go through here.

use std::path::Path;

/// Options whose value names a server or holds a credential.
const SERVERS: [&str; 2] = ["--kafka-bootstrap", "--postgres-url"];
const OUT: &str = "--out";
const REDACTED: &str = "<redacted>";
const PATH: &str = "<path>";

/// `text` on one line.
pub(crate) fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Where in `text` something starts that must not be published, and what to
/// put there.
fn private_part(text: &str, home: Option<&str>) -> Option<(usize, &'static str)> {
    let urls = ["postgres://", "postgresql://"].map(|p| (text.find(p), "<url>"));
    let paths = ["/Users/", "/home/", "/root/"].map(|p| (text.find(p), PATH));
    let home = home.filter(|home| home.len() > 1);
    let home = (home.and_then(|home| text.find(home)), PATH);
    urls.into_iter()
        .chain(paths)
        .chain([home])
        .filter_map(|(at, with)| Some((at?, with)))
        .min_by_key(|(at, _)| *at)
}

/// Where the path at the start of `text` ends: at a quote, a comma, a
/// semicolon, a `)`, a `|`, a colon before a space, or the end. Spaces do not
/// end it: a directory name may hold one, and what follows a path in the same
/// clause is lost rather than a part of the path kept.
fn path_end(text: &str) -> usize {
    let ends = |&(at, c): &(usize, char)| match c {
        '"' | '\'' | ',' | ';' | ')' | '|' => true,
        ':' => text[at + 1..]
            .chars()
            .next()
            .is_none_or(char::is_whitespace),
        _ => false,
    };
    text.char_indices()
        .find(ends)
        .map_or(text.len(), |(at, _)| at)
}

/// `text` without paths under a home directory and without database URLs.
pub(crate) fn scrubbed(text: &str) -> String {
    let home = std::env::var("HOME").ok();
    let line = |mut rest: &str| {
        let mut out = String::new();
        while let Some((at, with)) = private_part(rest, home.as_deref()) {
            out.push_str(&rest[..at]);
            out.push_str(with);
            let private = &rest[at..];
            let end = if with == "<url>" {
                private.find(char::is_whitespace).unwrap_or(private.len())
            } else {
                path_end(private)
            };
            rest = &private[end..];
        }
        out + rest
    };
    text.split('\n').map(line).collect::<Vec<_>>().join("\n")
}

/// [`scrubbed`], on one line.
pub(crate) fn published_text(text: &str) -> String {
    // Line by line first: a path is cut to the end of its line at most.
    one_line(&scrubbed(text))
}

/// The value of the option `--out` as it may be published. An absolute path
/// names a directory of the machine wherever it is.
fn published_out(value: &str) -> String {
    if Path::new(value).is_absolute() {
        PATH.to_owned()
    } else {
        published_arg(value)
    }
}

/// An argument up to what is private in it, which may hold spaces and any
/// other character.
fn published_arg(arg: &str) -> String {
    match private_part(arg, std::env::var("HOME").ok().as_deref()) {
        Some((at, with)) => format!("{}{with}", &arg[..at]),
        None => arg.to_owned(),
    }
}

/// A command line as it may be published: the program by its name, no server
/// address, no path under a home directory and no absolute `--out`. Applied
/// again it changes nothing.
pub(crate) fn command_line(command_line: &[String]) -> Vec<String> {
    let mut before = "";
    let args = command_line.iter().enumerate().map(|(n, arg)| {
        let option = std::mem::replace(&mut before, arg);
        if n == 0 {
            let name = Path::new(arg).file_name().unwrap_or_default();
            return name.to_string_lossy().into_owned();
        }
        if SERVERS.contains(&option) {
            return REDACTED.to_owned();
        }
        if option == OUT {
            return published_out(arg);
        }
        match arg.split_once('=') {
            Some((name, _)) if SERVERS.contains(&name) => format!("{name}={REDACTED}"),
            Some((OUT, value)) => format!("{OUT}={}", published_out(value)),
            _ => published_arg(arg),
        }
    });
    args.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_under_a_home_directory_is_cut() {
        assert_eq!(scrubbed("a /Users/x/y, b"), "a <path>, b");
        assert_eq!(
            scrubbed("unix:///home/x/d.sock\n  kept /tmp/kafka-logs"),
            "unix://<path>\n  kept /tmp/kafka-logs"
        );
        assert_eq!(scrubbed("at postgres://u:p@h/d"), "at <url>");
    }

    #[test]
    fn a_directory_name_with_a_space_leaves_no_tail() {
        assert_eq!(
            scrubbed("open /Users/John Smith/My Results/x: denied"),
            "open <path>: denied"
        );
        assert_eq!(scrubbed("| \"/home/a b/c\" | 1 |"), "| \"<path>\" | 1 |");
    }

    #[test]
    fn a_note_of_several_lines_becomes_one_without_paths() {
        let note = "docker: cannot connect\n  to unix:///Users/someone/x y/z.\n try again";
        let expected = "docker: cannot connect to unix://<path> try again";
        assert_eq!(published_text(note), expected);
    }

    #[test]
    fn a_command_line_names_no_directory_of_the_machine_and_no_server() {
        let line = |args: &[&str]| args.iter().map(|a| (*a).to_owned()).collect::<Vec<_>>();
        let published = command_line(&line(&[
            "/Users/someone/truso-bench",
            "--out",
            "/Users/someone/x y/z",
            "--out=/Volumes/Some Disk/z",
            "--out=results/a",
            "--kafka-bootstrap",
            "host:1",
            "--postgres-url=postgres://u:p@h/d",
            "--kafka-container",
            "k",
            "all",
        ]));
        let expected = line(&[
            "truso-bench",
            "--out",
            "<path>",
            "--out=<path>",
            "--out=results/a",
            "--kafka-bootstrap",
            "<redacted>",
            "--postgres-url=<redacted>",
            "--kafka-container",
            "k",
            "all",
        ]);
        assert_eq!(published, expected);
        assert_eq!(command_line(&published), expected);
    }
}
