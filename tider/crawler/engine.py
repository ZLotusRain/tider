import time
import socket
from threading import Event, Lock

from tider import signals, Request, Item
from tider.crawler import state
from tider.network import Response
from tider.exceptions import SpiderShutdown, SpiderTerminate
from tider.utils.decorators import inthread
from tider.utils.log import get_logger
from tider.utils.imports import symbol_by_name
from tider.utils.misc import build_from_crawler

logger = get_logger(__name__)

MAX_INTERVAL_TIME = 10 * 60


def active_thread_count():
    from threading import enumerate
    return sum(1 for t in enumerate()
               if not t.name.startswith('Dummy-'))


def _blank_item_request(item: Item):

    def _item_callback(r):
        yield item

    return Request.blank(callback=_item_callback)


class HeartEngine:
    """Heart Engine to run the spider."""

    explorer_cls = 'tider.crawler.explorer:Explorer'
    parser_cls = 'tider.crawler.parser:Parser'
    scheduler_cls = 'tider.crawler.scheduler:Scheduler'

    def __init__(self, crawler, scheduler_cls=None, on_spider_closed=None):
        self.crawler = crawler
        self.settings = crawler.settings

        self.spider = None
        self.broker = None
        scheduler_cls = self._get_scheduler_class(scheduler_cls=scheduler_cls)
        self.scheduler = build_from_crawler(scheduler_cls, crawler)

        self.parser = symbol_by_name(self.parser_cls)(crawler=crawler)
        self.explorer = build_from_crawler(symbol_by_name(self.explorer_cls), crawler)

        self.running = False
        self.paused = False
        self.polling = False
        self.connection = self.crawler.connection

        self._spider_closed = Event()
        self._is_shutdown = Event()
        if on_spider_closed is not None:
            signals.spider_closed.connect(on_spider_closed, sender=self)
        self.start_time = None

    def _get_scheduler_class(self, scheduler_cls=None) -> type:
        from tider.crawler.scheduler import BaseScheduler

        scheduler_cls = scheduler_cls or self.scheduler_cls
        scheduler_cls = symbol_by_name(scheduler_cls)
        if not issubclass(scheduler_cls, BaseScheduler):
            raise TypeError(
                f"The provided scheduler class ({scheduler_cls.__name__})"
                " does not fully implement the scheduler interface"
            )
        return scheduler_cls

    def pause(self):
        self.paused = True

    def unpause(self):
        self.paused = False

    def create_message_handler(self, message_handler=None):
        assert self.spider is not None  # typing

        spider = self.spider
        message_handler = message_handler or spider.start_requests
        stats = self.crawler.stats

        def on_message_received(message, payload, no_ack=True, **_):
            if message is not None:
                stats.inc_value('message/count')
            if not no_ack:
                from tider import Promise

                def _ack_message():
                    message.ack()
                    stats.inc_value('message/count/acked')

                promise = Promise(reqs=message_handler(message=payload), callback=_ack_message)
                start_requests = iter(promise.then())
            else:
                start_requests = iter(message_handler(message=payload) or [])
            while start_requests is not None:
                if self._spider_closed.is_set():
                    if hasattr(start_requests, 'close'):
                        start_requests.close()
                    break

                if self.paused:
                    self.crawler.sleep(1)
                    continue

                # no need to double-check to make sure terminate immediately
                # because after scheduler closed no request can be scheduled.
                while (
                    not self.needs_backout()
                    and not self._overload()
                    and self._next_request_from_scheduler() is not None
                ):
                    self.crawler.sleep(0)

                if not self.needs_backout() and not self._overload() and len(self.scheduler) < self.crawler.concurrency * 2:
                    # noinspection PyBroadException
                    try:
                        request = next(start_requests)
                    except StopIteration:
                        start_requests = None
                    except Exception:
                        if hasattr(start_requests, 'close'):
                            start_requests.close()
                        logger.error('Error while obtaining start requests', exc_info=True)
                    else:
                        if request:
                            if isinstance(request, Request):
                                request.meta.setdefault("is_start_request", True)
                            self.schedule_request(request)
                # maybe switch greenlet
                self.crawler.sleep(0.01)

        return on_message_received

    def on_start_requests_scheduled(self, loop=False, **_):
        while self.active():
            self.polling = True
            scheduled = 0
            while (
                not self.needs_backout()
                and not self._overload()
                and self._next_request_from_scheduler()
                and scheduled < self.crawler.concurrency + 1  # to avoid infinite loop due to concurrency limit.
            ):
                scheduled += 1
                # don't judge spider_closed event because the spider_closed
                # event will be set after start_requests iterated in dummy broker.
                self.crawler.sleep(5e-3)
            self.polling = False
            if not loop:
                break
            # maybe switch greenlet
            self.crawler.sleep(0.01)  # avoid stuck in threads.

    @inthread(name='Poller')
    def _poll(self):
        while self.active():
            self.polling = True
            while (
                not self.needs_backout()
                and not self._overload()
                and self._next_request_from_scheduler()
            ):
                # don't judge spider_closed event because the spider_closed
                # event will be set after start_requests iterated in dummy broker.
                self.crawler.sleep(0.001)
            self.polling = False
            # maybe switch greenlet
            self.crawler.sleep(0.001)

    def _next_request_from_scheduler(self):
        request = self.scheduler.next_request()
        if request is not None:
            self.explorer.fetch(request)
        return request

    def active(self):
        # spider might be closed by other components.
        return not self._is_shutdown.is_set() and (not self._spider_closed.is_set() or self._check_if_active())

    def _check_if_active(self):
        flag = False
        for _ in range(5):
            flag = (self.polling or
                    self.explorer.active() or
                    self.parser.active() or
                    self.scheduler.has_pending_requests())
            if flag:
                return flag
            # consider some message queues like redis
            self.crawler.sleep(0.15)
        return flag

    def maybe_wakeup(self):
        self.explorer.maybe_wakeup()

    def needs_backout(self):
        return self.explorer.needs_backout()

    def drain_control_events(self, timeout=0.5):
        # Pidbox owns the control connection once enabled.  Draining the same
        # Kombu/Redis connection from the engine thread races with pidbox
        # channel close/reconnect and can leave kombu's poller with stale fds.
        if self.crawler.pidbox is not None:
            # Control events are drained by the dedicated pidbox loop.  Keep
            # the engine loop cooperative without spinning when it is idle.
            self.crawler.sleep(timeout)
            return
        self.connection.drain_events(timeout=timeout)

    def start(self, spider, broker):
        if self.running:
            raise RuntimeError("Engine already running")
        self.running = True

        self.spider = spider
        self.broker = broker

        start_time = self.start_time = round(time.time(), 4)
        format_start_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(int(start_time)))
        self.crawler.stats.set_value("time/start_time", start_time)
        self.crawler.stats.set_value("time/start_time/format", format_start_time)

        on_response = self.create_response_handler()
        self.explorer.async_explore(on_response=on_response)
        on_message = self.create_message_handler()
        on_message_consumed = self.on_start_requests_scheduled
        self.broker.consume(transport=self.crawler.broker_transport,
                            queues=self.settings.getlist('BROKER_QUEUES'),
                            on_message=on_message, on_message_consumed=on_message_consumed)

        last_error_time = last_failure_time = None
        while self.active():
            try:
                state.maybe_shutdown()
                # maybe stuck here when using threads
                # and gevent monkey patch at the same time
                self.drain_control_events(timeout=0.5)  # keep CPU active.
            except self.connection.connection_errors:
                # will be reconnected in pidbox
                pass
            except socket.timeout:
                pass
            except (SpiderShutdown, SpiderTerminate):  # control shutdown
                return self.close_spider(spider, reason='shutdown')
            self.maybe_wakeup()
            last_error_time, last_failure_time = self._flush_errors_and_failures(last_error_time, last_failure_time)
            self.explorer.clear_idle_conns()
        # Workers may stop before the engine enters the loop again.
        if state.stop_requested() or state.terminate_requested():
            return self.close_spider(spider, reason='shutdown')
        self.close_spider(spider, reason='finished')
        self.crawler.backend.mark_as_done()

    def _flush_errors_and_failures(self, last_error_time=None, last_failure_time=None):
        meta = self.crawler.spider.meta
        store_snapshot = False
        if meta.get('errors') or meta.get('failures'):
            if meta['errors'] and last_error_time != meta['errors'][-1]['time']:
                store_snapshot = True
                last_error_time = meta['errors'][-1]['time']
            if meta['failures'] and last_failure_time != meta['failures'][-1]['time']:
                store_snapshot = True
                last_failure_time = meta['failures'][-1]['time']
        if store_snapshot:
            self.crawler.backend.store_snapshot()
        if 'errors' in meta:
            del meta['errors'][:-10]  # atomic operation and thread safe
        if 'failures' in meta:
            del meta['failures'][:-10]
        return last_error_time, last_failure_time

    def _overload(self):
        limit = self.crawler.concurrency * 2
        inflight = (
            len(self.explorer.queue)
            + len(self.explorer.transferring)
            + len(self.parser.queue)
            + len(self.parser.parsing)
        )
        itemproc = self.parser.itemproc
        return inflight >= limit or itemproc.needs_backout()

    def schedule_request(self, request):
        if isinstance(request, Item):
            request = _blank_item_request(item=request)
        if not self.scheduler.enqueue_request(request):
            logger.error(f"Request dropped: {request}")
            self.crawler.stats.inc_value("request/dropped")
            request.close()

    def create_response_handler(self):
        async_parse = self.crawler.settings.getbool('PARSER_ASYNC_START')
        overload = self._overload
        schedule_request = self.schedule_request

        self.parser.start()
        immediate_parse = self.parser.parse
        if async_parse:
            parse = self.parser.enqueue_parser
        else:
            parse = immediate_parse
        overload_drain_lock = Lock()

        def close_result(result):
            if isinstance(result, Request):
                request = result
            else:
                request = result.request
                result.close()
            if request is not None:
                request.close()

        def shutdown_requested():
            return (
                (self._is_shutdown.is_set() and self._spider_closed.is_set())
                or state.stop_requested()
                or state.terminate_requested()
            )

        def on_response(result):
            if not isinstance(result, (Request, Response)):
                raise TypeError(f"Incorrect type: expected Request, Response or Failure, "
                                f"got {type(result)}: {result!r}")
            immediate_download = result.meta.get('immediate_download')
            drain_acquired = False
            try:
                while shutdown_requested() or (not immediate_download and overload()):
                    if shutdown_requested():
                        close_result(result)
                        return
                    drain_acquired = overload_drain_lock.acquire(blocking=False)
                    if drain_acquired:
                        # Let any completed response drain overload without
                        # waiting for the oldest transport to finish.
                        break
                    self.crawler.sleep(0.01)
                if isinstance(result, Request):
                    # if processed in explorer,
                    # the frame may be stuck for limited queue size.
                    schedule_request(result)
                else:
                    if not result.request.meta.get('immediate_parse'):
                        parse(result)
                    else:
                        immediate_parse(result)
            finally:
                if drain_acquired:
                    overload_drain_lock.release()

        return on_response

    def force_clean(self):
        self.scheduler.clear()
        self.explorer.queue.clear()
        self.parser.queue.clear()

    def close(self):
        """Gracefully close the engine."""
        if self.running:
            return self.stop()  # will also close spider and other active components
        if self.spider is not None:
            return self.close_spider(self.spider, reason="shutdown")  # will also close other active components
        self.explorer.close(reason='shutdown')
        self.parser.close(reason='shutdown')
        self.scheduler.close(reason='shutdown')

    def stop(self):
        if not self.running:
            raise RuntimeError("Engine not running")
        self.running = False

        if self.spider is not None:
            self.close_spider(self.spider, reason="shutdown")
        else:
            self.explorer.close(reason='shutdown')
            self.parser.close(reason='shutdown')
            self.scheduler.close(reason='shutdown')
        signals.engine_stopped.send(sender=self.crawler.hostname)

    def close_spider(self, spider, reason="cancelled"):
        logger.info("Closing spider (%(reason)s)", {'reason': reason}, extra={'spider': spider})

        # set anyway.
        self._is_shutdown.set()
        self._spider_closed.set()

        end_time = round(time.time(), 4)
        format_end_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(int(end_time)))
        self.crawler.stats.set_value("time/end_time", end_time)
        self.crawler.stats.set_value("time/end_time/format", format_end_time)
        consumed_time = int(end_time - self.crawler.stats.get_value('time/start_time', end_time))
        self.crawler.stats.set_value("time/consumed_time", consumed_time)

        # Stop ingress and queued work before waiting for parser/explorer pools.
        self.broker.stop()
        self.scheduler.close(reason=reason)
        self.parser.close(reason=reason)
        self.explorer.close(reason=reason)

        self.spider.close(reason=reason)

        self.crawler.stats.close_spider(spider, reason=reason)
        setattr(self, 'spider', None)

        self.crawler.crawling = False  # finish crawling.
        signals.spider_closed.send(sender=self)

        logger.info("Spider closed (%(reason)s)", {'reason': reason})
