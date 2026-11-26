import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import simpleeval

from tider import Request, Response
from tider.spiders.graph.spider import Page, _safe_lambda_exec


class GraphExtractionTests(unittest.TestCase):
    def test_value_and_context_expressions(self):
        self.assertEqual(_safe_lambda_exec('lambda value: int(value.strip()) + 1', ' 4 ', {}), 5)
        self.assertEqual(_safe_lambda_exec('lambda v, ctx: v + ctx.get("offset")', 4, {'offset': 2}), 6)
        self.assertEqual(_safe_lambda_exec('lambda v: {"values": [v, v + 1]}', 4, {}), {'values': [4, 5]})

    def test_rejects_global_access_and_imports(self):
        expressions = [
            'lambda v: globals()["__builtins__"]["__import__"]("os").getcwd()',
            'lambda v: __import__("re")',
            'lambda v: open("unused")',
            'lambda v: v.__class__',
            'lambda v: getattr(v, "__class__")',
        ]
        for expression in expressions:
            with self.subTest(expression=expression):
                with self.assertRaises((simpleeval.FunctionNotDefined, simpleeval.FeatureNotAvailable)):
                    _safe_lambda_exec(expression, 'value', {})

    def test_rejects_arbitrary_context_methods(self):
        target = Mock()
        with self.assertRaises(simpleeval.FeatureNotAvailable):
            _safe_lambda_exec('lambda v, ctx: ctx["target"].run()', None, {'target': target})
        target.run.assert_not_called()

    def test_rejects_non_lambda_and_unsupported_signatures(self):
        for expression in ['str(1)', 'lambda: 1', 'lambda a, b, c: a', 'lambda *args: 1',
                           'lambda v, *, ctx: v', 'lambda v=open("unused"): v']:
            with self.subTest(expression=expression):
                with self.assertRaises(ValueError):
                    _safe_lambda_exec(expression, None, {})

    def test_extraction_failure_propagates(self):
        page = Page(SimpleNamespace(), 'extract')
        with self.assertRaises(ZeroDivisionError):
            page.extract({'value': 'raw', 'on_extract': 'lambda value: 1 / 0'})


class GraphRequestTests(unittest.TestCase):
    def page(self, **kwargs):
        spider = SimpleNamespace(headers={}, finalize_item=lambda item: iter([item]))
        request = kwargs.pop('request', {'url': 'https://example.test/'})
        return Page(spider, 'list', request=request, **kwargs)

    def parse(self, page, page_num):
        request = page.gen_request(context={'page_num': page_num})
        response = Response.dummy(request=request, text='<html></html>')
        response.status_code = 200
        try:
            outputs = list(page.parse(response))
            for output in outputs:
                if isinstance(output, Request):
                    self.addCleanup(output.close)
            return outputs
        finally:
            try:
                response.close()
            finally:
                request.close()

    def test_preserves_proxy_schema(self):
        for schema in [0, 2]:
            with self.subTest(schema=schema):
                page = self.page(request={'url': 'https://example.test/', 'proxy_schema': schema})
                request = page.gen_request()
                self.addCleanup(request.close)
                self.assertEqual(request.proxy_schema, schema)

    def test_preserves_proxy_hook_override(self):
        page = self.page()
        page.update_request_kwargs = lambda kwargs: kwargs.update(proxy_schema=3)
        request = page.gen_request()
        self.addCleanup(request.close)
        self.assertEqual(request.proxy_schema, 3)

    def test_batch_stops_at_total_page(self):
        outputs = self.parse(self.page(total_page=5), 1)
        self.assertEqual([request.cb_kwargs['page_num'] for request in outputs], [2, 3, 4, 5])

    def test_unknown_total_with_items_prefetches_ten_pages(self):
        page = self.page(total_page=-1, items={'fields': {'name': {'value': 'item'}}})
        outputs = self.parse(page, 1)
        self.assertEqual(outputs[0], {'name': 'item'})
        self.assertEqual([output.cb_kwargs['page_num'] for output in outputs if isinstance(output, Request)], list(range(2, 12)))

    def test_last_page_advances_to_next_stage(self):
        page = self.page(total_page=5)
        page.gen_next_pages = Mock(return_value=iter(['next-stage']))
        self.assertEqual(self.parse(page, 5), ['next-stage'])


if __name__ == '__main__':
    unittest.main()
