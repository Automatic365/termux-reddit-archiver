"""Offline regression tests for v1.12.0; no network or Android dependency."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlparse, parse_qs

import reddit_archive as app


def post(i, ts=100, url=None, **kw):
    return dict(id=i, author="Example", created_utc=ts, title="test",
                url=url or f"https://i.redd.it/{i}.jpg", **kw)


def listing(posts, after=None):
    return {"data": {"children": [{"data": p} for p in posts], "after": after}}


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.dest = self.root / "posts.json"
        self.state_path = self.root / "state.json"
        self.addCleanup(patch.stopall)
        patch.object(app.time, "sleep").start()

    def test_union_even_if_first_source_empty(self):
        def request(url):
            host = urlparse(url).hostname
            if host == "www.reddit.com":
                return listing([])
            if "arctic" in host:
                return {"data": []}
            return {"data": [post("extra")]} if "before=" not in url else {"data": []}
        with patch.object(app, "request_json", side_effect=request):
            posts, error = app.fetch_all_posts("Example", self.dest)
        self.assertIsNone(error)
        self.assertEqual([p["id"] for p in posts], ["extra"])
        self.assertTrue(app.read_json(self.root / "metadata_checkpoint.json", {})["pullpush"]["complete"])

    def test_live_cursor_merge_and_archive_only_post(self):
        def request(url):
            host = urlparse(url).hostname
            q = parse_qs(urlparse(url).query)
            if host == "www.reddit.com":
                if "after" not in q:
                    return listing([post("same", 300, "https://i.redd.it/fresh.jpg")], "t3_same")
                return listing([post("live", 200)])
            if "arctic" in host and "before" not in q:
                return {"data": [post("same", 300, "https://i.redd.it/stale.jpg"), post("old", 100)]}
            return {"data": []}
        app.write_json(self.dest, [post("same", 300, "https://i.redd.it/cached.jpg")])
        with patch.object(app, "request_json", side_effect=request):
            posts, error = app.fetch_all_posts("Example", self.dest)
        self.assertIsNone(error)
        self.assertEqual([p["id"] for p in posts], ["same", "live", "old"])
        self.assertEqual(posts[0]["url"], "https://i.redd.it/fresh.jpg")
        self.assertEqual(app.merge_post(posts[0], post("same", 300, "https://i.redd.it/older.jpg"), "pullpush")["url"], posts[0]["url"])

    def test_archives_refresh_cached_fields(self):
        self.assertEqual(app.merge_post(post("a", url="old"), post("a", url="new"), "arctic_shift")["url"], "new")

    def test_partial_error_retains_other_results(self):
        def request(url):
            if "reddit.com/user/" in url:
                raise HTTPError(url, 403, "Forbidden", {}, None)
            if "arctic" in url and "before=" not in url:
                return {"data": [post("a")]}
            return {"data": []}
        with patch.object(app, "request_json", side_effect=request):
            posts, error = app.fetch_all_posts("Example", self.dest)
        self.assertEqual(len(posts), 1)
        self.assertIn("403", error)
        self.assertNotIn("live_reddit", app.read_json(self.root / "metadata_checkpoint.json", {}))

    def test_refresh_keeps_cache_and_resets_cursor(self):
        app.write_json(self.dest, [post("cached")])
        cp = self.root / "metadata_checkpoint.json"
        app.write_json(cp, {"arctic_shift": {"complete": True, "newest": 500, "before": 10}})
        calls = []
        def request(url):
            calls.append(url)
            if "reddit.com/user/" in url:
                return listing([])
            if "arctic" in url and "before=" not in url:
                return {"data": [post("old", 1)]}
            return {"data": []}
        with patch.object(app, "request_json", side_effect=request):
            posts, _ = app.fetch_all_posts("Example", self.dest, refresh=True)
        self.assertEqual({p["id"] for p in posts}, {"cached", "old"})
        self.assertTrue(any("arctic" in url and "before=" not in url for url in calls))

    def test_diagnose_does_not_write(self):
        app.write_json(self.dest, [post("cached")])
        old = self.dest.read_bytes()
        with patch.object(app, "request_json", side_effect=lambda url: listing([]) if "reddit.com/user/" in url else {"data": []}):
            app.fetch_all_posts("Example", self.dest, refresh=True, diagnose=True)
        self.assertEqual(self.dest.read_bytes(), old)
        self.assertFalse((self.root / "metadata_checkpoint.json").exists())

    def test_limited_run_does_not_change_checkpoint_and_checks_every_source(self):
        cp = self.root / "metadata_checkpoint.json"
        app.write_json(cp, {"arctic_shift": {"complete": True, "newest": 500}})
        old = cp.read_bytes()
        def request(url):
            if "reddit.com/user/" in url: return listing([post("live", 200)], "more")
            return {"data": [post("arctic" if "arctic" in url else "pull", 300)]}
        with patch.object(app, "request_json", side_effect=request) as mock:
            posts, error = app.fetch_all_posts("Example", self.dest, 1)
        self.assertEqual(mock.call_count, 3)
        self.assertEqual(len(posts), 3)
        self.assertIsNone(error)
        self.assertEqual(cp.read_bytes(), old)

    def test_malformed_response_not_empty(self):
        for bad in ({"error": 403}, {"data": [None]}, {"data": {"children": [5]}}):
            with self.assertRaises(ValueError):
                app.normalize_post_response(bad)

    def test_live_old_failed_post_lookup(self):
        def request(url):
            if "api/info.json" in url: return listing([post("failed", url="https://i.redd.it/fresh.jpg")])
            if "reddit.com/user/" in url: return listing([])
            return {"data": []}
        with patch.object(app, "request_json", side_effect=request):
            posts, err = app.fetch_all_posts("Example", self.dest, failed_post_ids={"failed"})
        self.assertIsNone(err)
        self.assertEqual(posts[0]["url"], "https://i.redd.it/fresh.jpg")

    def test_404_retry_budget_and_override(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        state = {key: {**item, "status": "failed_404"}}
        def gone(url, destination): raise HTTPError(url, 404, "not found", {}, None)
        with patch.object(app, "download_url", side_effect=gone) as mock:
            for _ in range(2):
                app.download_items([item], self.root, state, self.state_path)
            self.assertEqual(state[key]["attempts"], 2)
            self.assertEqual(state[key]["status"], "permanently_unavailable")
            app.download_items([item], self.root, state, self.state_path)
            self.assertEqual(mock.call_count, 4)
            app.download_items([item], self.root, state, self.state_path, retry_failed=True)
            self.assertEqual(mock.call_count, 6)
            self.assertEqual(state[key]["attempts"], 1)

    def test_pullpush_inclusive_ties_and_exclusion(self):
        source = app.SOURCES["pullpush"]
        responses = [
            {"data": [post("a", 200), post("b", 100)]},
            {"data": [post("c", 100)]},
            {"data": [post("d", 90)]},
            {"data": []},
        ]
        pages = []
        with patch.object(app, "request_json", side_effect=responses) as mock:
            app.crawl_source(source, "Example", None, None,
                             lambda batch, cursor, newest, excluded: pages.append((batch, cursor, excluded)))
        self.assertEqual([x[1:] for x in pages], [(100, ["b"]), (100, ["b", "c"]), (90, ["d"])])
        queries = [parse_qs(urlparse(c.args[0]).query) for c in mock.call_args_list]
        self.assertEqual(queries[1]["before"], ["100"])
        self.assertEqual(queries[1]["exclude_ids"], ["b"])
        self.assertEqual(queries[2]["exclude_ids"], ["b,c"])

    def test_pullpush_resume_excludes_old_boundary(self):
        with patch.object(app, "request_json", return_value={"data": []}) as mock:
            app.crawl_source(app.SOURCES["pullpush"], "Example", 100, None, lambda *a: False, ["b", "c"])
        q = parse_qs(urlparse(mock.call_args.args[0]).query)
        self.assertEqual(q["before"], ["100"])
        self.assertEqual(q["exclude_ids"], ["b,c"])

    def test_pullpush_repeated_pages_not_marked_complete(self):
        source = app.SOURCES["pullpush"]
        with patch.object(app, "request_json", return_value={"data": [post("a", 100)]}):
            with self.assertRaisesRegex(ValueError, "ignored boundary exclusions"):
                app.crawl_source(source, "Example", None, None, lambda *a: False)

    def test_pullpush_ignores_date_filter_not_marked_complete(self):
        with patch.object(app, "request_json", return_value={"data": [post("a", 200)]}):
            with self.assertRaisesRegex(ValueError, "ignored the requested date boundary"):
                app.crawl_source(app.SOURCES["pullpush"], "Example", 100, None, lambda *a: False)

    def test_legacy_404_budget_applied_without_network(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        state = {key: {**item, "status": "failed_404", "attempts": 2}}
        with patch.object(app, "download_url") as mock:
            app.download_items([item], self.root, state, self.state_path)
        mock.assert_not_called()
        self.assertEqual(state[key]["status"], "permanently_unavailable")

    def test_new_urls_reopen_exhausted_item(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        state = {key: {**item, "status": "permanently_unavailable", "attempts": 5}}
        item["fallback_urls"] = ["https://preview.redd.it/a.jpg?fresh"]
        def recover(url, destination):
            if url == item["url"]: raise HTTPError(url, 404, "", {}, None)
            destination.write_bytes(b"test")
        with patch.object(app, "download_url", side_effect=recover):
            self.assertEqual(app.download_items([item], self.root, state, self.state_path), (1, 0))
        self.assertEqual(state[key]["status"], "downloaded")

    def test_transient_failures_not_exhausted(self):
        item = app.extract_media([post("a")])[0][0]
        state = {}
        with patch.object(app, "download_url", side_effect=TimeoutError()):
            for _ in range(6):
                app.download_items([item], self.root, state, self.state_path)
        self.assertEqual(state[item["media_id"]]["attempts"], 0)
        self.assertEqual(state[item["media_id"]]["status"], "failed")

    def test_success_and_duplicate_statuses_preserved(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        for status in ["downloaded", "existing", "deleted_exact_duplicate", "deleted_visual_duplicate"]:
            state = {key: {**item, "status": status}}
            with patch.object(app, "download_url") as mock:
                app.download_items([item], self.root, state, self.state_path, retry_failed=True)
            mock.assert_not_called()
            self.assertEqual(state[key]["status"], status)

    def test_local_summary_missing_empty_and_verified(self):
        (self.root / "ok.jpg").write_bytes(b"media")
        (self.root / "empty.jpg").touch()
        state = {"a": {"status": "downloaded", "file": "ok.jpg"},
                 "b": {"status": "existing", "file": "missing.jpg"},
                 "c": {"status": "downloaded", "file": "empty.jpg"},
                 "d": {"status": "deleted_exact_duplicate", "file": "old.jpg"}}
        self.assertEqual(app.local_summary(self.root, state),
                         {"verified": 1, "missing": 2, "files": 1})

    def test_check_local_is_offline_and_read_only(self):
        with patch.object(app.sys, "argv", ["reddit-archive", "Example", "--check-local",
                                            "--manifest-dir", str(self.root / "manifest"),
                                            "--media-root", str(self.root / "media")]), patch.object(app, "fetch_all_posts") as fetch:
            self.assertEqual(app.main(), 0)
        fetch.assert_not_called()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_missing_archive_only_restored_with_flag(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        state = {key: {**item, "status": "downloaded", "file": "original.jpg", "sha256": "old"}}
        def restore(url, path):
            path.write_bytes(b"media")
        with patch.object(app, "download_url", side_effect=restore) as mock:
            self.assertEqual(app.download_items([item], self.root, state, self.state_path), (0, 0))
            mock.assert_not_called()
            self.assertEqual(app.download_items([item], self.root, state, self.state_path, restore_missing=True), (1, 0))
            self.assertEqual(mock.call_count, 1)
            self.assertEqual(app.download_items([item], self.root, state, self.state_path, restore_missing=True), (0, 0))
            self.assertEqual(mock.call_count, 1)
        self.assertTrue((self.root / "original.jpg").exists())
        self.assertEqual(state[key]["previous_archive"]["sha256"], "old")

    def test_missing_restore_failure_preserves_history(self):
        item = app.extract_media([post("a")])[0][0]
        key = item["media_id"]
        state = {key: {**item, "status": "downloaded", "file": "original.jpg"}}
        with patch.object(app, "download_url", side_effect=TimeoutError()) as mock:
            self.assertEqual(app.download_items([item], self.root, state, self.state_path, restore_missing=True), (0, 1))
            before = mock.call_count
            app.download_items([item], self.root, state, self.state_path)
            self.assertEqual(mock.call_count, before)
        self.assertEqual(state[key]["previous_archive"]["status"], "downloaded")
        self.assertEqual(app.local_summary(self.root, state)["missing"], 1)

    def test_dedup_shared_filename_does_not_delete_file(self):
        path = self.root / "same.jpg"
        path.write_bytes(b"media")
        state = {"old": {"status": "downloaded", "file": path.name},
                 "alias": {"status": "existing", "file": path.name}}
        with patch.object(app, "image_fingerprint", return_value=None):
            self.assertEqual(app.deduplicate(self.root, state, self.state_path), 0)
        self.assertTrue(path.exists())
        self.assertTrue(state["alias"]["duplicate_alias"])

    def test_duplicate_removes_only_distinct_files(self):
        for name in ["a.jpg", "b.jpg"]:
            (self.root / name).write_bytes(b"same bytes")
        state = {"a": {"status": "downloaded", "file": "a.jpg", "created_utc": 1},
                 "b": {"status": "downloaded", "file": "b.jpg", "created_utc": 2}}
        with patch.object(app, "image_fingerprint", return_value=None):
            self.assertEqual(app.deduplicate(self.root, state, self.state_path), 1)
        self.assertTrue((self.root / "a.jpg").exists())
        self.assertFalse((self.root / "b.jpg").exists())

    def test_hyphen_username_and_diagnose_main(self):
        with patch.object(app.sys, "argv", ["reddit-archive", "-prettyGF-", "--diagnose", "--manifest-dir", str(self.root / "manifests"), "--media-root", str(self.root / "media")]), patch.object(app, "fetch_all_posts", return_value=([], None)) as mock:
            self.assertEqual(app.main(), 0)
        self.assertEqual(mock.call_args.args[0], "-prettyGF-")
        self.assertEqual(list(self.root.iterdir()), [])

    def test_legacy_checkpoint_upgrade(self):
        app.write_json(self.root / "metadata_checkpoint.json", {"complete": True, "before": 10})
        self.assertEqual(app.load_checkpoint(self.root / "metadata_checkpoint.json", [post("cached")])["arctic_shift"]["newest"], 100)

    def test_gallery_reddit_video_and_external_media(self):
        gallery = post("a", url="https://www.reddit.com/gallery/a", is_gallery=True, gallery_data={"items": [{"media_id": "pic"}]}, media_metadata={"pic": {"m": "image/jpeg", "s": {"u": "https://preview.redd.it/pic.jpeg"}}})
        video = post("b", url="https://v.redd.it/xyz", secure_media={"reddit_video": {"fallback_url": "https://v.redd.it/xyz/DASH_720.mp4", "hls_url": "https://v.redd.it/xyz/HLSPlaylist.m3u8"}})
        items, _ = app.extract_media([gallery, video, post("c", url="https://example.com/video.mp4"), post("d", url="https://example.com/image.jpg")])
        self.assertEqual(len(items), 4)
        self.assertIn("https://i.redd.it/pic.jpeg", items[0]["fallback_urls"])
        self.assertTrue(items[1]["hls_url"])

    def test_update_installs_new_version_atomically(self):
        prefix = self.root / "prefix"
        (prefix / "bin").mkdir(parents=True)
        installed = prefix / "bin" / "reddit-archive"
        installed.write_text('VERSION = "1.11.0"\n')
        source = Path(app.__file__).read_bytes()
        with patch.dict(os.environ, {"PREFIX": str(prefix)}), patch.object(app, "request", return_value=io.BytesIO(source)):
            self.assertEqual(app.update_self(), 0)
        self.assertEqual(installed.read_bytes(), source)
        self.assertTrue(os.access(installed, os.X_OK))


if __name__ == "__main__":
    unittest.main()
