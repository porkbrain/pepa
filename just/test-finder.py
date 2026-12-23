"""Finds the test functions in Rust sources, ignoring helpers, strings and comments.

Loaded by path from `just/patterns.py`, as `python3 -I` leaves a script's
directory off the import path.
"""

import pathlib
import re

NON_NEWLINE = re.compile(r"[^\n]")
RUST_PUNCT = re.compile(r"//|/\*|\"|'")
RAW_PREFIX = re.compile(r"(?<!\w)(?:b|c)?r(#*)$")
BYTE_C_PREFIX = re.compile(r"(?<!\w)[bc]$")
CHAR_REST = re.compile(r"(?:\\(?:u\{[0-9A-Fa-f_]+\}|x[0-9A-Fa-f]{2}|[^\n])|[^'\\\r\n])'")
BLOCK_COMMENT_TOKEN = re.compile(r"/\*|\*/")
STRING_REST = re.compile(r'(?:\\.|[^"\\])*"', re.DOTALL)
FN = re.compile(r"(?<!r#)\bfn\s+(?:r#)?(\w+)")
QUALIFIER_WORDS = frozenset(("pub", "async", "const", "unsafe", "extern"))
TEST_ATTRIBUTE = re.compile(r"^#\[\s*(?:::)?(?:\w+::)*(?:test|test_case|rstest)\b")
PROPTEST = re.compile(r"\bproptest!\s*\{")


def _blank_preserving_newlines(text):
    return NON_NEWLINE.sub(" ", text)


def _mask_rust_non_code(code):
    """Replace Rust comments and string/char literals with spaces, keeping newlines."""
    out = []
    pos = 0
    length = len(code)
    while pos < length:
        match = RUST_PUNCT.search(code, pos)
        if match is None:
            out.append(code[pos:])
            break
        start, end = match.span()
        token = match.group(0)
        if token == "//":
            nl = code.find("\n", end)
            scan = length if nl == -1 else nl
            out.append(code[pos:start])
            out.append(" " * (scan - start))
            pos = scan
        elif token == "/*":
            depth = 1
            scan = end
            while depth > 0:
                inner = BLOCK_COMMENT_TOKEN.search(code, scan)
                if inner is None:
                    scan = length
                    break
                depth += 1 if inner.group(0) == "/*" else -1
                scan = inner.end()
            out.append(code[pos:start])
            out.append(_blank_preserving_newlines(code[start:scan]))
            pos = scan
        elif token == '"':
            raw = RAW_PREFIX.search(code, max(pos, start - 64), start)
            if raw is not None:
                lit_start = raw.start()
                closing = '"' + raw.group(1)
                found = code.find(closing, end)
                scan = length if found == -1 else found + len(closing)
                out.append(code[pos:lit_start])
                out.append(_blank_preserving_newlines(code[lit_start:scan]))
                pos = scan
            else:
                prefix = BYTE_C_PREFIX.search(code, max(pos, start - 2), start)
                lit_start = prefix.start() if prefix is not None else start
                rest = STRING_REST.match(code, end)
                scan = length if rest is None else rest.end()
                out.append(code[pos:lit_start])
                out.append(_blank_preserving_newlines(code[lit_start:scan]))
                pos = scan
        else:
            char_rest = CHAR_REST.match(code, end)
            if char_rest is not None:
                lit_start = (
                    start - 1
                    if start > pos
                    and code[start - 1] == "b"
                    and (start - 1 == 0 or not (code[start - 2].isalnum() or code[start - 2] == "_"))
                    else start
                )
                scan = char_rest.end()
                out.append(code[pos:lit_start])
                out.append(" " * (scan - lit_start))
                pos = scan
            else:
                out.append(code[pos:end])
                pos = end
    return "".join(out)


def _rstrip_index(code, end):
    while end > 0 and code[end - 1].isspace():
        end -= 1
    return end


def _strip_qualifiers(code, end):
    """Walk backward past `pub(...)`, `pub`, `async`, `const`, `unsafe`, `extern`."""
    while end > 0:
        if code[end - 1] == ")":
            depth, i = 0, end - 1
            while i >= 0:
                if code[i] == ")":
                    depth += 1
                elif code[i] == "(":
                    depth -= 1
                    if depth == 0:
                        break
                i -= 1
            if i < 0 or depth != 0:
                break
            before = _rstrip_index(code, i)
            word_start = before
            while word_start > 0 and (code[word_start - 1].isalnum() or code[word_start - 1] == "_"):
                word_start -= 1
            if code[word_start:before] != "pub":
                break
            end = _rstrip_index(code, word_start)
            continue
        word_start = end
        while word_start > 0 and (code[word_start - 1].isalnum() or code[word_start - 1] == "_"):
            word_start -= 1
        if code[word_start:end] in QUALIFIER_WORDS:
            end = _rstrip_index(code, word_start)
            continue
        break
    return end


def attributes_before(code, at):
    """The attributes right above the item whose `fn` starts at `at`."""
    end = _strip_qualifiers(code, _rstrip_index(code, at))
    found = []
    while end > 0 and code[end - 1] == "]":
        depth, i = 0, end - 1
        while i >= 0:
            ch = code[i]
            if ch == "]":
                depth += 1
            elif ch == "[":
                depth -= 1
                if depth == 0:
                    break
            i -= 1
        if i < 1 or code[i - 1] != "#":
            break
        found.append(code[i - 1 : end])
        end = _rstrip_index(code, i - 1)
    return found


def proptest_bodies(code):
    """Brace-depth-1 spans inside each `proptest! { ... }` block."""
    for match in PROPTEST.finditer(code):
        depth = 1
        span_start = match.end()
        for i in range(match.end(), len(code)):
            ch = code[i]
            if ch == "{":
                if depth == 1:
                    yield range(span_start, i)
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    if i > span_start:
                        yield range(span_start, i)
                    break
                if depth == 1:
                    span_start = i + 1


def test_locations_in(code):
    """The `(1-based line, name)` of every Rust test function in `code`."""
    if "test" not in code:
        return []
    masked = _mask_rust_non_code(code)
    bodies = list(proptest_bodies(masked))
    locations = []
    line = 1
    last = 0
    for match in FN.finditer(masked):
        if any(TEST_ATTRIBUTE.match(a) for a in attributes_before(masked, match.start())) or any(
            match.start() in body for body in bodies
        ):
            pos = match.start(1)
            line += masked.count("\n", last, pos)
            last = pos
            locations.append((line, match.group(1)))
    return locations


def tests_in(code):
    """The names of the test functions in Rust `code`."""
    return {name for _, name in test_locations_in(code)}


def functions_in():
    read = {}

    def functions(file):
        if file not in read:
            path = pathlib.Path(file)
            read[file] = tests_in(path.read_text(encoding="utf-8")) if path.is_file() else None
        return read[file]

    return functions
