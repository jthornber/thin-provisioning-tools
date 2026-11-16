use anyhow::Result;

mod common;

use common::cache::*;
use common::common_args::*;
use common::fixture::*;
use common::input_arg::*;
use common::program::*;
use common::target::*;
use common::test_dir::*;

//------------------------------------------

const USAGE: &str = "Dump the cache metadata to stdout in XML format

Usage: cache_dump [OPTIONS] <INPUT>

Arguments:
  <INPUT>  Specify the input device to dump

Options:
  -h, --help           Print help
  -o, --output <FILE>  Specify the output file rather than stdout
  -r, --repair         Repair the metadata whilst dumping it
  -V, --version        Print version";

//------------------------------------------

struct CacheDump;

impl<'a> Program<'a> for CacheDump {
    fn name() -> &'a str {
        "cache_dump"
    }

    fn cmd<I>(args: I) -> Command
    where
        I: IntoIterator,
        I::Item: Into<std::ffi::OsString>,
    {
        cache_dump_cmd(args)
    }

    fn usage() -> &'a str {
        USAGE
    }

    fn arg_type() -> ArgType {
        ArgType::InputArg
    }

    fn bad_option_hint(option: &str) -> String {
        msg::bad_option_hint(option)
    }
}

impl<'a> InputProgram<'a> for CacheDump {
    fn mk_valid_input(td: &mut TestDir) -> Result<std::path::PathBuf> {
        mk_valid_md(td)
    }

    fn file_not_found() -> &'a str {
        msg::FILE_NOT_FOUND
    }

    fn missing_input_arg() -> &'a str {
        msg::MISSING_INPUT_ARG
    }

    fn corrupted_input() -> &'a str {
        msg::BAD_SUPERBLOCK
    }
}

//------------------------------------------

test_accepts_help!(CacheDump);
test_accepts_version!(CacheDump);
test_rejects_bad_option!(CacheDump);

test_missing_input_arg!(CacheDump);
test_input_file_not_found!(CacheDump);
test_input_cannot_be_a_directory!(CacheDump);
test_unreadable_input_file!(CacheDump);

test_readonly_input_file!(CacheDump);

//------------------------------------------

// TODO: share with thin_dump
#[test]
fn dump_restore_cycle() -> Result<()> {
    let mut td = TestDir::new()?;
    let md = mk_valid_md(&mut td)?;
    let output = run_ok_raw(cache_dump_cmd(args![&md]))?;

    let xml = td.mk_path("meta.xml");
    write_file(&xml, &output.stdout)?;

    let md2 = mk_zeroed_md(&mut td)?;
    run_ok(cache_restore_cmd(args!["-i", &xml, "-o", &md2]))?;

    let output2 = run_ok_raw(cache_dump_cmd(args![&md2]))?;
    assert_eq!(output.stdout, output2.stdout);

    Ok(())
}

//------------------------------------------
// test dirty flags with and without clean shutdown

fn count_mappings(xml: &str, dirty: bool) -> usize {
    xml.matches(&format!("dirty=\"{}\"", dirty)).count()
}

fn dump_keeps_dirty_flags_with_clean_shutdown(metadata_version: u8) -> Result<()> {
    let mut td = TestDir::new()?;
    let md = mk_valid_md_with_version(&mut td, metadata_version)?;
    assert!(get_clean_shutdown(&md)?);
    let xml = run_ok(cache_dump_cmd(args![&md]))?;
    assert!(count_mappings(&xml, true) > 0);
    assert!(count_mappings(&xml, false) > 0);
    Ok(())
}

// The kernel treats every mapped block as dirty after an unclean shutdown,
// since the stored dirty flags may be stale. cache_dump should do the same.
fn dump_marks_all_mappings_dirty_without_clean_shutdown(metadata_version: u8) -> Result<()> {
    let mut td = TestDir::new()?;
    let md = mk_valid_md_with_version(&mut td, metadata_version)?;
    let before = run_ok(cache_dump_cmd(args![&md]))?;
    let nr_mappings = count_mappings(&before, true) + count_mappings(&before, false);

    unset_clean_shutdown(&md)?;
    let after = run_ok(cache_dump_cmd(args![&md]))?;
    assert_eq!(count_mappings(&after, false), 0);
    assert_eq!(count_mappings(&after, true), nr_mappings);
    Ok(())
}

#[test]
fn dump_v1_keeps_dirty_flags_with_clean_shutdown() -> Result<()> {
    dump_keeps_dirty_flags_with_clean_shutdown(1)
}

#[test]
fn dump_v1_marks_all_mappings_dirty_without_clean_shutdown() -> Result<()> {
    dump_marks_all_mappings_dirty_without_clean_shutdown(1)
}

#[test]
fn dump_v2_keeps_dirty_flags_with_clean_shutdown() -> Result<()> {
    dump_keeps_dirty_flags_with_clean_shutdown(2)
}

#[test]
fn dump_v2_marks_all_mappings_dirty_without_clean_shutdown() -> Result<()> {
    dump_marks_all_mappings_dirty_without_clean_shutdown(2)
}

//------------------------------------------
// test the raw dump

// --raw shows the stored dirty flags and superblock flags, not what the
// kernel would load.
fn dump_raw_keeps_stored_flags_without_clean_shutdown(metadata_version: u8) -> Result<()> {
    let mut td = TestDir::new()?;
    let md = mk_valid_md_with_version(&mut td, metadata_version)?;
    let before = run_ok(cache_dump_cmd(args![&md]))?;
    assert!(count_mappings(&before, false) > 0);

    unset_clean_shutdown(&md)?;
    let raw = run_ok(cache_dump_cmd(args!["--raw", &md]))?;
    assert!(raw.contains("flags=\"0\""));
    assert_eq!(count_mappings(&raw, false), count_mappings(&before, false));
    assert_eq!(count_mappings(&raw, true), count_mappings(&before, true));
    Ok(())
}

#[test]
fn dump_raw_v1_keeps_stored_flags_without_clean_shutdown() -> Result<()> {
    dump_raw_keeps_stored_flags_without_clean_shutdown(1)
}

#[test]
fn dump_raw_v2_keeps_stored_flags_without_clean_shutdown() -> Result<()> {
    dump_raw_keeps_stored_flags_without_clean_shutdown(2)
}

// Restoring a raw dump of unclean metadata must not mark it cleanly shut
// down, or the kernel would trust the stale dirty flags.
fn raw_dump_restore_keeps_unclean_shutdown(metadata_version: u8) -> Result<()> {
    let mut td = TestDir::new()?;
    let md = mk_valid_md_with_version(&mut td, metadata_version)?;
    let before = run_ok(cache_dump_cmd(args![&md]))?;
    let nr_mappings = count_mappings(&before, true) + count_mappings(&before, false);

    unset_clean_shutdown(&md)?;
    let raw = run_ok_raw(cache_dump_cmd(args!["--raw", &md]))?;
    let xml = td.mk_path("meta.xml");
    write_file(&xml, &raw.stdout)?;

    let md2 = mk_zeroed_md(&mut td)?;
    let version = format!("--metadata-version={}", metadata_version);
    run_ok(cache_restore_cmd(args!["-i", &xml, "-o", &md2, &version]))?;
    assert!(!get_clean_shutdown(&md2)?);

    let raw2 = run_ok_raw(cache_dump_cmd(args!["--raw", &md2]))?;
    assert_eq!(raw.stdout, raw2.stdout);
    let after = run_ok(cache_dump_cmd(args![&md2]))?;
    assert_eq!(count_mappings(&after, false), 0);
    assert_eq!(count_mappings(&after, true), nr_mappings);
    Ok(())
}

#[test]
fn raw_dump_restore_v1_keeps_unclean_shutdown() -> Result<()> {
    raw_dump_restore_keeps_unclean_shutdown(1)
}

#[test]
fn raw_dump_restore_v2_keeps_unclean_shutdown() -> Result<()> {
    raw_dump_restore_keeps_unclean_shutdown(2)
}

//------------------------------------------
// test no stderr on broken pipe errors

#[test]
fn no_stderr_on_broken_pipe_xml() -> Result<()> {
    common::piping::test_no_stderr_on_broken_pipe::<CacheDump>(mk_valid_md, &[])
}

#[test]
fn no_stderr_on_broken_fifo_xml() -> Result<()> {
    common::piping::test_no_stderr_on_broken_fifo::<CacheDump>(mk_valid_md, &[])
}

//------------------------------------------
