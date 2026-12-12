"""
dbt_fetcher 单元测试 (不访问网络, 不依赖 pytest)

用法:
    python quickbi/test_dbt_fetcher_unit.py
"""

import os
import sys
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quickbi import dbt_fetcher
from datetime import datetime

from quickbi.dbt_fetcher import DbtFetcher, is_retryable_error, resolve_fetch_date


class RetryableErrorTest(unittest.TestCase):

    def test_existing_retryable_errors_still_match(self):
        for msg in [
            "Error: ServiceUnavailable code: 503, The request has failed",
            "Read timeout on endpoint",
            "Datasource.Sql.ExecuteFailed: query failed",
        ]:
            self.assertTrue(is_retryable_error(msg), msg)

    def test_cross_border_connection_errors_are_retryable(self):
        for msg in [
            "{'message': \"('Connection aborted.', ConnectionResetError(104, 'Connection reset by peer'))\"}",
            "{'message': \"('Connection aborted.', RemoteDisconnected('Remote end closed connection without response'))\"}",
        ]:
            self.assertTrue(is_retryable_error(msg), msg)

    def test_permanent_errors_are_not_retryable(self):
        for msg in [
            "Error: InvalidAccessKeyId.NotFound code: 404",
            "Error: Forbidden code: 403, no permission",
            "Error: InvalidParameter code: 400, api_id not found",
        ]:
            self.assertFalse(is_retryable_error(msg), msg)


class ConcurrentFetchTest(unittest.TestCase):
    """按投手并发拉取: 结果顺序稳定、每个投手恰好拉一次、线程各用各的 client"""

    def _make_fetcher(self):
        with patch.object(dbt_fetcher, 'Client') as client_cls:
            client_cls.side_effect = lambda *a, **k: object()
            fetcher = DbtFetcher()
        return fetcher

    def test_rows_cover_every_optimizer_in_stable_order(self):
        fetcher = self._make_fetcher()
        optimizers = [f'opt{i:02d}' for i in range(12)]
        dim = [{'optimizer': o, 'channel': 'meta', 'drama_id': 'd1'} for o in optimizers]

        def fake_call(api_id, date_from, date_to, extra=None, max_retries=3):
            if api_id == dbt_fetcher.AGG_API:
                return [{'total_spend': str(len(optimizers) * 10.0), 'row_count': 1}]
            if api_id == dbt_fetcher.DIMCOUNT_API:
                return dim
            opt = extra['optimizer']
            return [{'optimizer': opt, 'spend': '10', 'kst_date': date_from,
                     'campaign_id': f'c-{opt}', 'country_code': 'US'}]

        with patch.object(fetcher, '_call', side_effect=fake_call):
            rows = fetcher.fetch_campaign_day('20260921')

        self.assertEqual([r['optimizer'] for r in rows], optimizers)

    def test_each_thread_gets_its_own_client(self):
        fetcher = self._make_fetcher()
        seen = {}  # 持有对象引用, 避免线程结束后对象回收导致 id 复用

        def record():
            seen[threading.get_ident()] = (fetcher._get_client(), fetcher._get_client())

        with patch.object(dbt_fetcher, 'Client', side_effect=lambda *a, **k: object()):
            threads = [threading.Thread(target=record) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        self.assertEqual(len(seen), 4)
        self.assertEqual(len({id(first) for first, _ in seen.values()}), 4,
                         "不同线程必须拿到不同的 client")
        for first, second in seen.values():
            self.assertIs(first, second, "同一线程内 client 必须复用")

    def test_worker_count_from_env(self):
        with patch.dict(os.environ, {'DBT_FETCH_WORKERS': '6'}):
            self.assertEqual(dbt_fetcher.fetch_workers(), 6)
        with patch.dict(os.environ, {'DBT_FETCH_WORKERS': 'abc'}):
            self.assertEqual(dbt_fetcher.fetch_workers(), 4)
        with patch.dict(os.environ, {'DBT_FETCH_WORKERS': '0'}):
            self.assertEqual(dbt_fetcher.fetch_workers(), 1)


class ResolveFetchDateTest(unittest.TestCase):
    """采集日期规则: KST 00 点这一班拉昨天 (日切班), 其余整点拉今天"""

    def test_midnight_run_fetches_the_day_that_just_ended(self):
        for minute in (0, 3, 59):
            date, mode = resolve_fetch_date(datetime(2026, 10, 5, 0, minute))
            self.assertEqual(date, '20261004', f'KST 00:{minute:02d}')
            self.assertEqual(mode, '日切班')

    def test_other_hours_fetch_today(self):
        for hour in (1, 9, 10, 23):
            date, mode = resolve_fetch_date(datetime(2026, 10, 5, hour, 0))
            self.assertEqual(date, '20261005', f'KST {hour:02d}:00')
            self.assertEqual(mode, '当天')

    def test_last_minute_of_day_still_fetches_today(self):
        date, _ = resolve_fetch_date(datetime(2026, 10, 4, 23, 59))
        self.assertEqual(date, '20261004')

    def test_explicit_date_wins_over_everything(self):
        date, mode = resolve_fetch_date(datetime(2026, 10, 5, 0, 3), argv_date='20260807', fetch_yesterday=True)
        self.assertEqual((date, mode), ('20260807', '指定日期'))

    def test_fetch_yesterday_flag_at_any_hour(self):
        for hour in (0, 8, 9, 15):
            date, mode = resolve_fetch_date(datetime(2026, 10, 5, hour, 40), fetch_yesterday=True)
            self.assertEqual((date, mode), ('20261004', 'T-1'), f'KST {hour:02d}:40')

    def test_month_boundary(self):
        date, _ = resolve_fetch_date(datetime(2026, 11, 1, 0, 2))
        self.assertEqual(date, '20261031')


class EmptyDramaSliceTest(unittest.TestCase):
    """按剧目细分时, 空剧目的行不能丢 (2026-11-13 采集因此连续校验失败, 实时播报中断)"""

    DATE = '20261113'
    CAP = dbt_fetcher.TRUNCATION_THRESHOLD

    def _fetcher(self, dim, detail):
        """detail: {过滤条件的 frozenset: 返回行}; 未登记的条件返回空"""
        with patch.object(dbt_fetcher, 'Client'):
            f = DbtFetcher()
        calls = []

        def fake_call(api_id, date_from, date_to, extra=None, max_retries=3):
            if api_id == dbt_fetcher.DIMCOUNT_API:
                return dim
            if api_id == dbt_fetcher.AGG_API:
                total = sum(float(r['spend']) for r in self._all_rows)
                return [{'total_spend': str(total), 'row_count': len(self._all_rows)}]
            key = frozenset((extra or {}).items())
            calls.append(dict(extra or {}))
            return detail.get(key, [])

        f._call = fake_call
        return f, calls

    @staticmethod
    def _rows(n, optimizer, channel, drama_id, spend):
        return [{'optimizer': optimizer, 'channel': channel, 'drama_id': drama_id,
                 'spend': str(spend), 'kst_date': '20261113', 'campaign_id': f'c-{drama_id}-{i}',
                 'country_code': 'US'} for i in range(n)]

    def _optimizer_case(self):
        drama_rows = self._rows(3, 'alvin', 'meta', 'd1', 10.0)
        empty_rows = self._rows(5, 'alvin', 'meta', '', 22.234)
        self._all_rows = drama_rows + empty_rows
        truncated = self._rows(self.CAP, 'alvin', 'meta', 'd1', 0.0)
        dim = [{'optimizer': 'alvin', 'channel': 'meta', 'drama_id': 'd1'},
               {'optimizer': 'alvin', 'channel': 'meta', 'drama_id': ''}]
        detail = {
            frozenset({'optimizer': 'alvin'}.items()): truncated,
            frozenset({'optimizer': 'alvin', 'channel': 'meta'}.items()): truncated,
            frozenset({'optimizer': 'alvin', 'channel': 'meta', 'drama_id': 'd1'}.items()): drama_rows,
            frozenset({'optimizer': 'alvin', 'channel': 'meta', 'drama_id': ''}.items()): empty_rows,
        }
        return self._fetcher(dim, detail)

    def test_optimizer_slice_has_empty_drama_split_does_not_drop_rows(self):
        """反例: 投手切片按剧目细分时, 空剧目的行不能丢"""
        f, _ = self._optimizer_case()
        rows = f._pull_sliced(self.DATE, {'optimizer': 'alvin'}, ['channel', 'drama_id'],
                              f._call(dbt_fetcher.DIMCOUNT_API, self.DATE, self.DATE))
        self.assertEqual(sum(1 for r in rows if r['drama_id'] == ''), 5, '空剧目的 5 行应全部拉到')

    def test_optimizer_slice_has_empty_drama_split_queries_empty_value(self):
        """反例: 空剧目要用 drama_id='' 单独拉一次"""
        f, calls = self._optimizer_case()
        f._pull_sliced(self.DATE, {'optimizer': 'alvin'}, ['channel', 'drama_id'],
                       f._call(dbt_fetcher.DIMCOUNT_API, self.DATE, self.DATE))
        self.assertIn({'optimizer': 'alvin', 'channel': 'meta', 'drama_id': ''}, calls,
                      '应以 drama_id=\'\' 单独拉空剧目切片')

    def test_optimizer_slice_has_empty_drama_full_day_passes_verification(self):
        """空剧目补上后, 全天校验应通过"""
        f, _ = self._optimizer_case()
        rows = f.fetch_campaign_day(self.DATE)
        self.assertEqual(len(rows), 8, '3 行有剧目 + 5 行空剧目')

    def test_no_optimizer_channel_has_empty_drama_split_does_not_drop_rows(self):
        """反例: 无投手行按剧目细分时, 空剧目的行也不能丢"""
        empty_rows = self._rows(4, '', 'organic', '', 1.5)
        drama_rows = self._rows(2, '', 'organic', 'd9', 2.0)
        self._all_rows = empty_rows + drama_rows
        dim = [{'optimizer': '', 'channel': 'organic', 'drama_id': 'd9'},
               {'optimizer': '', 'channel': 'organic', 'drama_id': ''}]
        detail = {
            frozenset({'channel': 'organic'}.items()): self._rows(self.CAP, '', 'organic', 'd9', 0.0),
            frozenset({'channel': 'organic', 'drama_id': 'd9'}.items()): drama_rows,
            frozenset({'channel': 'organic', 'drama_id': ''}.items()): empty_rows,
        }
        f, _ = self._fetcher(dim, detail)
        rows = f.fetch_campaign_day(self.DATE)
        self.assertEqual(sum(1 for r in rows if r['drama_id'] == ''), 4, '无投手空剧目的 4 行应全部拉到')

    def test_slice_without_empty_drama_split_unchanged(self):
        """没有空剧目时, 细分行为与原来一致, 不多发请求"""
        drama_rows = self._rows(3, 'kimi', 'meta', 'd1', 10.0)
        self._all_rows = drama_rows
        truncated = self._rows(self.CAP, 'kimi', 'meta', 'd1', 0.0)
        dim = [{'optimizer': 'kimi', 'channel': 'meta', 'drama_id': 'd1'}]
        detail = {
            frozenset({'optimizer': 'kimi'}.items()): truncated,
            frozenset({'optimizer': 'kimi', 'channel': 'meta'}.items()): truncated,
            frozenset({'optimizer': 'kimi', 'channel': 'meta', 'drama_id': 'd1'}.items()): drama_rows,
        }
        f, calls = self._fetcher(dim, detail)
        rows = f._pull_sliced(self.DATE, {'optimizer': 'kimi'}, ['channel', 'drama_id'], dim)
        self.assertEqual(len(rows), 3, '行数不变')
        self.assertEqual(len(calls), 3, '不应多出请求')


class CampaignApiSourceTest(unittest.TestCase):

    def test_full_day_fetch_calls_only_ab_dataset_apis(self):
        with patch.object(dbt_fetcher, 'Client'):
            f = DbtFetcher()
        called = set()

        def fake_call(api_id, date_from, date_to, extra=None, max_retries=3):
            called.add(api_id)
            if api_id == dbt_fetcher.AGG_API:
                return [{'total_spend': '10', 'row_count': 1}]
            if api_id == dbt_fetcher.DIMCOUNT_API:
                return [{'optimizer': 'alvin', 'channel': 'meta', 'drama_id': 'd1'}]
            return [{'optimizer': 'alvin', 'spend': '10', 'kst_date': date_from,
                     'campaign_id': 'c1', 'country_code': 'US'}]

        f._call = fake_call
        f.fetch_campaign_day('20261212')

        self.assertEqual(called, {'90ef9abd2a8a', '0ae7df4fa8a3', 'b2a7f74c668a'},
                         '明细/聚合/维度清单都应读 [AB] 新表的接口, 不应再调旧表接口')


if __name__ == '__main__':
    unittest.main(verbosity=2)
