#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>

#include <affine/affine_task.hpp>
#include <affine/main_thread_executor.hpp>
#include <affine/root_scope.hpp>
#include <affine/serial_executor.hpp>

#if defined(AFFINE_TEST_HAS_STDEXEC)
#  include <affine/stdexec.hpp>
#  include <exec/single_thread_context.hpp>
#  include <exec/split.hpp>
#  include <exec/task.hpp>
#endif

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <memory>
#include <thread>
#include <vector>

class host_queue {
public:
    void enqueue(std::function<void()> callback) {
        {
            std::lock_guard lock(_mutex);
            _queue.push_back(std::move(callback));
        }
        _condition.notify_one();
    }

    template<class Predicate>
    void pump_until(Predicate&& done) {
        while (!done()) {
            std::function<void()> callback;
            {
                std::unique_lock lock(_mutex);
                _condition.wait(lock, [&] { return !_queue.empty(); });
                callback = std::move(_queue.front());
                _queue.pop_front();
            }
            callback();
        }
    }

    bool empty() const {
        std::lock_guard lock(_mutex);
        return _queue.empty();
    }

private:
    mutable std::mutex _mutex;
    std::condition_variable _condition;
    std::deque<std::function<void()>> _queue;
};

struct worker_awaitable {
    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> continuation) const {
        std::thread([continuation] {
            continuation.resume();
        }).detach();
    }

    int await_resume() const noexcept { return 7; }
};

class manual_executor {
public:
    explicit manual_executor(std::thread::id owner = std::this_thread::get_id())
        : _state(std::make_shared<state>(owner)) {}

    bool is_current_thread() const noexcept {
        return std::this_thread::get_id() == _state->_owner;
    }

    bool schedule(std::coroutine_handle<> handle) {
        std::lock_guard lock(_state->_mutex);
        _state->_queue.push_back(handle);
        _state->_condition.notify_one();
        return true;
    }

    template<class Predicate>
    void run_until(Predicate&& done) {
        REQUIRE(is_current_thread());
        while (!done()) {
            std::coroutine_handle<> next;
            {
                std::unique_lock lock(_state->_mutex);
                _state->_condition.wait(lock, [&] {
                    return !_state->_queue.empty();
                });
                next = _state->_queue.front();
                _state->_queue.pop_front();
            }
            next.resume();
        }
    }

    void drain() {
        REQUIRE(is_current_thread());
        for (;;) {
            std::coroutine_handle<> next;
            {
                std::lock_guard lock(_state->_mutex);
                if (_state->_queue.empty())
                    return;
                next = _state->_queue.front();
                _state->_queue.pop_front();
            }
            next.resume();
        }
    }

private:
    struct state {
        explicit state(std::thread::id owner) : _owner(owner) {}
        std::thread::id _owner;
        std::mutex _mutex;
        std::condition_variable _condition;
        std::deque<std::coroutine_handle<>> _queue;
    };
    std::shared_ptr<state> _state;
};

struct inline_executor {
    bool is_current_thread() const noexcept { return true; }

    bool schedule(std::coroutine_handle<> handle) const {
        handle.resume();
        return true;
    }
};

affine::affine_task<int, manual_executor> answer(manual_executor executor) {
    co_return 42;
}

affine::affine_task<int, manual_executor> nested(manual_executor executor) {
    co_return co_await answer(executor);
}

affine::affine_task<int, manual_executor> default_executor_child() {
    co_return 42;
}

affine::affine_task<int, manual_executor> default_executor_parent() {
    co_return co_await default_executor_child();
}

template<class Executor>
affine::affine_task<void, Executor> mark_ran(Executor executor, bool& ran) {
    ran = true;
    co_return;
}

template<class Executor>
affine::affine_task<void, Executor> observe_stop(
    Executor executor, bool& observed) {
    const auto token = co_await affine::this_task::stop_token;
    observed = token.stop_requested();
    co_return;
}

template<class Executor>
affine::affine_task<void, Executor> observe_nested_stop(
    Executor executor, bool& observed) {
    co_await observe_stop(executor, observed);
    co_return;
}

affine::affine_task<void, manual_executor> observe_cross_executor_stop(
    manual_executor executor, bool& observed) {
    co_await observe_stop(inline_executor{}, observed);
}

affine::affine_task<bool, affine::serial_executor> observe_serial_executor(
    affine::serial_executor expected) {
    co_return expected.is_current_thread();
}

affine::affine_task<bool, affine::serial_executor> observe_inherited_serial_executor(
    affine::serial_executor expected) {
    const bool child_used_parent = co_await observe_serial_executor(expected);
    co_return child_used_parent && expected.is_current_thread();
}

affine::affine_task<void, affine::serial_executor> shutdown_scope(
    affine::root_scope& scope) {
    scope.shutdown_and_wait();
    co_return;
}

struct executor_switch_observation {
    bool child_used_second = false;
    bool parent_returned_to_first = false;
};

affine::affine_task<executor_switch_observation, affine::serial_executor>
observe_explicit_serial_executor_switch(affine::serial_executor first,
                                        affine::serial_executor second) {
    executor_switch_observation result;
    result.child_used_second =
        co_await observe_serial_executor(second).scheduleOn(second);
    result.parent_returned_to_first = first.is_current_thread();
    co_return result;
}

affine::affine_task<int, manual_executor> arbitrary_awaitable(
    manual_executor executor, bool& resumed_on_owner) {
    const auto value = co_await worker_awaitable{};
    resumed_on_owner = executor.is_current_thread();
    co_return value;
}

template<class Executor>
affine::affine_task<void, Executor> scoped_arbitrary_awaitable(
    Executor executor, bool& resumed_on_owner) {
    (void)co_await worker_awaitable{};
    resumed_on_owner = executor.is_current_thread();
}

struct resume_on {
    affine::serial_executor executor;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> continuation) {
        if (!executor.schedule(continuation))
            throw std::runtime_error("worker rejected continuation");
    }

    void await_resume() const noexcept {}
};

affine::affine_task<void, affine::main_thread_executor> hop_through_worker(
    affine::main_thread_executor executor,
    affine::serial_executor worker,
    int hops,
    int& completed_hops) {
    for (int hop = 0; hop < hops; ++hop) {
        co_await resume_on{worker};
        ++completed_hops;
    }
}

TEST_CASE("sync_wait drives the affine executor on its owner thread") {
    manual_executor executor;
    CHECK(affine::sync_wait(answer(executor)) == 42);
}

TEST_CASE("nested tasks preserve executor affinity") {
    manual_executor executor;
    CHECK(affine::sync_wait(nested(executor)) == 42);
}

TEST_CASE("nested tasks inherit a default-constructed parent executor") {
    CHECK(affine::sync_wait(default_executor_parent()) == 42);
}

TEST_CASE("task body does not run before start") {
    manual_executor executor;
    bool ran = false;

    auto task = mark_ran(executor, ran);

    CHECK_FALSE(ran);
    affine::sync_wait(std::move(task));
    CHECK(ran);
}

TEST_CASE("tasks expose cooperative cancellation through their context") {
    manual_executor executor;
    bool observed = false;
    auto task = observe_stop(executor, observed);

    CHECK(task.request_stop());
    CHECK_FALSE(task.request_stop());
    affine::sync_wait(std::move(task));
    CHECK(observed);
}

TEST_CASE("nested tasks inherit cooperative cancellation") {
    manual_executor executor;
    bool observed = false;
    auto task = observe_nested_stop(executor, observed);

    CHECK(task.request_stop());
    affine::sync_wait(std::move(task));
    CHECK(observed);
}

TEST_CASE("tasks on another executor inherit cooperative cancellation") {
    manual_executor executor;
    bool observed = false;
    auto task = observe_cross_executor_stop(executor, observed);

    CHECK(task.request_stop());
    affine::sync_wait(std::move(task));
    CHECK(observed);
}

TEST_CASE("unbound child tasks inherit their parent executor") {
    affine::single_thread_context context;
    auto executor = context.get_executor();

    CHECK(affine::sync_wait(
        observe_inherited_serial_executor(executor).scheduleOn(executor)));

    context.shutdown_and_wait();
}

TEST_CASE("scheduleOn switches between instances of one executor type") {
    affine::single_thread_context first_context;
    affine::single_thread_context second_context;
    auto first = first_context.get_executor();
    auto second = second_context.get_executor();

    const auto observation = affine::sync_wait(
        observe_explicit_serial_executor_switch(first, second).scheduleOn(first));

    CHECK(observation.child_used_second);
    CHECK(observation.parent_returned_to_first);

    first_context.shutdown_and_wait();
    second_context.shutdown_and_wait();
}

TEST_CASE("spawn rejects an unbound root task") {
    affine::single_thread_context context;
    auto root = affine::create_root_scope();
    bool ran = false;

    CHECK_THROWS_AS(
        affine::spawn(mark_ran(context.get_executor(), ran), root),
        std::invalid_argument);

    root.shutdown_and_wait();
    context.shutdown_and_wait();
}

TEST_CASE("arbitrary awaitables hop the continuation back to the executor") {
    manual_executor executor;
    bool resumed_on_owner = false;

    CHECK(affine::sync_wait(arbitrary_awaitable(executor, resumed_on_owner)) == 7);
    CHECK(resumed_on_owner);
}

TEST_CASE("root scope owns an active task until drain completes") {
    manual_executor executor;
    bool resumed_on_owner = false;
    auto scope = affine::create_root_scope();

    affine::spawn(scoped_arbitrary_awaitable(executor, resumed_on_owner), scope);
    scope.close();
    scope.drain();

    CHECK(resumed_on_owner);
}

TEST_CASE("root shutdown waits for work on a serial executor") {
    affine::single_thread_context context;
    auto executor = context.get_executor();
    bool resumed_on_owner = false;
    auto scope = affine::create_root_scope();

    affine::spawn(
        scoped_arbitrary_awaitable(executor, resumed_on_owner)
            .scheduleOn(executor),
        scope);
    scope.shutdown_and_wait();

    CHECK(resumed_on_owner);
    context.shutdown_and_wait();
}

TEST_CASE("root shutdown drains from the serial executor thread") {
    affine::single_thread_context context;
    auto executor = context.get_executor();
    bool resumed_on_owner = false;
    auto scope = affine::create_root_scope();

    affine::spawn(
        scoped_arbitrary_awaitable(executor, resumed_on_owner)
            .scheduleOn(executor),
        scope);
    affine::sync_wait(shutdown_scope(scope).scheduleOn(executor));

    CHECK(resumed_on_owner);
    context.shutdown_and_wait();
}

TEST_CASE("child shutdown drains while the executor remains open") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    bool parent_resumed = false;
    bool child_resumed = false;
    auto root = affine::create_root_scope();
    auto parent = affine::spawn(
        scoped_arbitrary_awaitable(executor, parent_resumed)
            .scheduleOn(executor),
        root);
    auto child = affine::spawn(
        scoped_arbitrary_awaitable(executor, child_resumed)
            .scheduleOn(executor),
        parent);

    parent.shutdown_and_wait();

    CHECK(parent.completed());
    CHECK(child.completed());
    CHECK(parent_resumed);
    CHECK(child_resumed);
    CHECK(executor.accepting());

    root.shutdown_and_wait();
    host.pump_until([&] { return host.empty(); });
}

TEST_CASE("worker-thread waits block without draining the owner executor") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    bool resumed_on_owner = false;
    auto root = affine::create_root_scope();
    auto child = affine::spawn(
        scoped_arbitrary_awaitable(executor, resumed_on_owner)
            .scheduleOn(executor),
        root);

    std::atomic<bool> wait_returned = false;
    std::thread waiter([&] {
        child.wait();
        wait_returned.store(true, std::memory_order_release);
    });

    host.pump_until([&] { return child.completed(); });
    waiter.join();

    CHECK(wait_returned.load(std::memory_order_acquire));
    CHECK(resumed_on_owner);
    CHECK(executor.accepting());

    root.shutdown_and_wait();
}

affine::affine_task<void, affine::main_thread_executor> two_worker_hops() {
    co_await worker_awaitable{};
    co_await worker_awaitable{};
}

TEST_CASE("a joining thread wakes when the host thread completes the task") {
    // The host thread and the joining thread both claim dispatched work. When
    // the host thread runs the last step, completion has to wake the joining
    // thread, which otherwise waits for work that never comes.
    host_queue host;
    std::atomic<bool> stop_host = false;
    std::thread host_thread([&] {
        host.pump_until([&] { return stop_host.load(std::memory_order_acquire); });
    });
    affine::main_thread_executor executor(
        host_thread.get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });
    auto root = affine::create_root_scope();

    for (int iteration = 0; iteration < 2000; ++iteration) {
        auto joined = std::make_shared<std::promise<void>>();
        auto result = joined->get_future();
        std::thread([&, joined] {
            {
                auto task = affine::spawn(two_worker_hops().scheduleOn(executor), root);
                task.shutdown_and_wait(true);
            }
            joined->set_value();
        }).detach();
        // On failure the joining thread stays blocked, and the scope
        // terminates when the test unwinds.
        if (result.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
            FAIL("joining thread did not wake in iteration " << iteration);
    }

    stop_host.store(true, std::memory_order_release);
    host.enqueue([] {});
    host_thread.join();
    root.shutdown_and_wait(true);
}

TEST_CASE("yield resumes a task from its executor's queue") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    int step = 0;
    auto root = affine::create_root_scope();
    auto task = affine::spawn(
        [](affine::main_thread_executor, int& step) -> affine::affine_task<void, affine::main_thread_executor> {
            step = 1;
            co_await affine::this_task::yield;
            step = 2;
        }(executor, step).scheduleOn(executor),
        root);

    CHECK(step == 1);
    host.pump_until([&] { return task.completed(); });
    CHECK(step == 2);
    root.shutdown_and_wait();
}

TEST_CASE("a task stopped while it yields ends without the host queue") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    bool stopped = false;
    auto root = affine::create_root_scope();
    auto task = affine::spawn(
        [](affine::main_thread_executor, bool& stopped) -> affine::affine_task<void, affine::main_thread_executor> {
            co_await affine::this_task::yield;
            stopped = (co_await affine::this_task::stop_token).stop_requested();
        }(executor, stopped).scheduleOn(executor),
        root);

    task.shutdown_and_wait();
    CHECK(task.completed());
    CHECK(stopped);
    root.shutdown_and_wait();
}

TEST_CASE("main thread executor bridges a host dispatch queue") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); },
        [&](std::function<bool()> done) { host.pump_until(std::move(done)); });

    bool ran = false;
    auto task = mark_ran(executor, ran).scheduleOn(executor);
    std::thread worker([&] { task.start(); });

    executor.run_until([&] { return task.done(); });
    worker.join();
    CHECK(ran);
}

TEST_CASE("closing main thread executor makes queued callbacks harmless") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    bool ran = false;
    auto task = mark_ran(executor, ran).scheduleOn(executor);
    std::thread worker([&] { task.start(); });
    worker.join();
    executor.close();
    executor.drain();

    host.pump_until([&] { return host.empty(); });
    CHECK(ran);
    CHECK(task.done());
    CHECK_FALSE(executor.accepting());
}

TEST_CASE("main thread executor drains claimed callbacks on its owner thread") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    bool ran = false;
    auto task = mark_ran(executor, ran).scheduleOn(executor);
    std::thread worker([&] { task.start(); });
    worker.join();

    executor.close();
    executor.drain();

    CHECK(ran);
    CHECK(task.done());
}

// The owner waits in a joining-thread drain while a worker schedules each
// continuation back onto it. Resuming the continuation finishes its co_await
// and frees the bridge frame holding the executor copy that schedule() was
// called on, possibly before schedule() returns. ASan catches it reliably.
TEST_CASE("main thread executor does not touch a scheduling copy after publishing") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });
    affine::single_thread_context worker;
    auto root = affine::create_root_scope();

    constexpr int rounds = 100;
    constexpr int hops = 100;
    int completed_hops = 0;
    for (int round = 0; round < rounds; ++round) {
        auto loading = affine::spawn(
            hop_through_worker(executor, worker.get_executor(), hops, completed_hops)
                .scheduleOn(executor),
            root);
        loading.shutdown_and_wait(true);
    }
    CHECK(completed_hops == rounds * hops);

    root.shutdown_and_wait();
    host.pump_until([&] { return host.empty(); });
    worker.shutdown_and_wait();
}

// Completion is published from final_suspend, after which the joining thread
// may destroy the task frame and its state. ASan catches it reliably.
TEST_CASE("a joining thread may retire a task frame once it completes") {
    affine::single_thread_context context;
    auto executor = context.get_executor();

    constexpr int rounds = 1000;
    int ran = 0;
    for (int round = 0; round < rounds; ++round) {
        bool round_ran = false;
        affine::sync_wait(mark_ran(executor, round_ran).scheduleOn(executor));
        ran += round_ran;
    }
    CHECK(ran == rounds);

    context.shutdown_and_wait();
}

#if defined(AFFINE_TEST_HAS_STDEXEC)
affine::affine_task<int, manual_executor> sender_awaitable(
    manual_executor executor) {
    co_return co_await stdexec::just(99);
}

using single_thread_scheduler = decltype(
    std::declval<exec::single_thread_context&>().get_scheduler());

affine::affine_task<int, manual_executor> asynchronous_sender_awaitable(
    manual_executor executor,
    single_thread_scheduler scheduler,
    bool& resumed_on_owner) {
    const auto result = co_await stdexec::starts_on(
        std::move(scheduler), stdexec::just(101));
    resumed_on_owner = executor.is_current_thread();
    co_return result;
}

affine::affine_task<void, manual_executor> observe_stdexec_stop(
    manual_executor executor, bool& observed) {
    const auto token = co_await stdexec::read_env(stdexec::get_stop_token);
    observed = token.stop_requested();
    co_return;
}

affine::affine_task<void, manual_executor> stopped_sender(
    manual_executor executor) {
    co_return co_await stdexec::just_stopped();
}

exec::task<int> foreign_task() {
    co_await worker_awaitable{};
    co_return 42;
}

affine::affine_task<int, affine::main_thread_executor> scoped_child_task(
    affine::main_thread_executor executor,
    bool& resumed_on_owner) {
    const auto result = co_await foreign_task();
    resumed_on_owner = executor.is_current_thread();
    co_return result;
}

affine::affine_task<void, affine::main_thread_executor> scoped_root_task(
    affine::main_thread_executor executor,
    int& result,
    bool& resumed_on_owner) {
    result = co_await scoped_child_task(executor, resumed_on_owner);
}

TEST_CASE("stdexec senders are adapted as affine awaitables") {
    manual_executor executor;
    CHECK(affine::sync_wait(sender_awaitable(executor)) == 99);
}

// AGENTIC: split supplies a non-copyable operation-state reference as its stop callback.
affine::affine_task<int, manual_executor> shared_sender_awaitable(
    manual_executor executor, int& calls) {
    auto shared = exec::split(stdexec::just() | stdexec::then([&calls] {
        ++calls;
        return 42;
    }));
    const int first = co_await shared;
    const int second = co_await shared;
    co_return first + second;
}

TEST_CASE("split senders can be awaited repeatedly from affine tasks") {
    manual_executor executor;
    int calls = 0;
    CHECK(affine::sync_wait(shared_sender_awaitable(executor, calls)) == 84);
    CHECK(calls == 1);
}

TEST_CASE("stdexec stop adapter borrows non-copyable callbacks and owns value callbacks") {
    struct callback {
        int& calls;
        std::unique_ptr<int> owned = std::make_unique<int>(1);
        void operator()() noexcept { calls += *owned; }
    };
    affine::stop_source source;
    affine::detail::stdexec_stop_token token(source.get_token());
    int borrowed_calls = 0, owned_calls = 0;
    callback borrowed{borrowed_calls};
    {
        affine::detail::stdexec_stop_token::callback_type<callback&> first(token, borrowed);
        affine::detail::stdexec_stop_token::callback_type<callback> second(token, callback{owned_calls});
        source.request_stop();
        CHECK(borrowed_calls == 1);
        CHECK(owned_calls == 1);
    }
    CHECK(borrowed.owned != nullptr);
}

TEST_CASE("asynchronous stdexec senders return to the affine executor") {
    exec::single_thread_context worker;
    manual_executor executor;
    bool resumed_on_owner = false;

    CHECK(affine::sync_wait(
        asynchronous_sender_awaitable(
            executor, worker.get_scheduler(), resumed_on_owner)
            .scheduleOn(executor)) == 101);
    CHECK(resumed_on_owner);
}

TEST_CASE("stdexec sender environment exposes the task stop token") {
    manual_executor executor;
    bool observed = false;
    auto task = observe_stdexec_stop(executor, observed);

    CHECK(task.request_stop());
    affine::sync_wait(std::move(task));
    CHECK(observed);
}

TEST_CASE("unwrapped stdexec stop becomes task cancellation") {
    manual_executor executor;
    CHECK_THROWS_AS(
        affine::sync_wait(stopped_sender(executor)),
        affine::operation_cancelled);
}

TEST_CASE("root scope drains a foreign task back onto the affine executor") {
    host_queue host;
    affine::main_thread_executor executor(
        std::this_thread::get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });

    int result = 0;
    bool resumed_on_owner = false;
    auto scope = affine::create_root_scope();
    affine::spawn(
        scoped_root_task(executor, result, resumed_on_owner)
            .scheduleOn(executor),
        scope);

    scope.close();
    scope.drain();

    CHECK(result == 42);
    CHECK(resumed_on_owner);
    CHECK_FALSE(executor.accepting());
    CHECK(host.empty());
}
#endif

#if defined(AFFINE_TEST_HAS_STDEXEC)
TEST_CASE("stdexec run loop wakes for concurrent producers") {
    exec::single_thread_context worker;
    std::atomic<int> completed{0};
    std::vector<std::thread> producers;
    for (int producer = 0; producer < 4; ++producer) {
        producers.emplace_back([&] {
            for (int item = 0; item < 500; ++item) {
                stdexec::sync_wait(stdexec::schedule(worker.get_scheduler()));
                ++completed;
            }
        });
    }
    for (auto& producer : producers) {
        producer.join();
    }
    CHECK(completed.load() == 2000);
}
#endif

namespace {
struct gate {
    std::mutex mutex;
    std::coroutine_handle<> waiter;
    bool opened = false;
    void open() {
        std::coroutine_handle<> resume;
        {
            std::lock_guard lock(mutex);
            opened = true;
            resume = std::exchange(waiter, {});
        }
        if (resume)
            resume.resume();
    }
    struct awaiter {
        gate* g;
        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h) {
            std::lock_guard lock(g->mutex);
            if (g->opened)
                return false;
            g->waiter = h;
            return true;
        }
        void await_resume() const noexcept {}
    };
    awaiter wait() { return {this}; }
};

affine::affine_task<void, affine::main_thread_executor> wait_for_gate(gate& g) {
    co_await g.wait();
}

affine::affine_task<void, affine::main_thread_executor> open_gate_from_host(gate& g) {
    co_await worker_awaitable{};
    g.open();
}
} // namespace

TEST_CASE("a joining thread wakes when another task's last step on the host thread resumes the task") {
    host_queue host;
    std::atomic<bool> stop_host = false;
    std::thread host_thread([&] {
        host.pump_until([&] { return stop_host.load(std::memory_order_acquire); });
    });
    affine::main_thread_executor executor(
        host_thread.get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });
    auto root = affine::create_root_scope();
    gate g;
    std::atomic<bool> joining = false;
    auto joined = std::make_shared<std::promise<void>>();
    auto result = joined->get_future();
    std::thread([&, joined] {
        {
            auto task = affine::spawn(wait_for_gate(g).scheduleOn(executor), root);
            joining.store(true);
            task.wait(true);
        }
        joined->set_value();
    }).detach();
    while (!joining.load())
        std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    auto opener = affine::spawn(open_gate_from_host(g).scheduleOn(executor), root);
    if (result.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
        FAIL("joining thread did not wake");
    opener.wait(true);
    stop_host.store(true, std::memory_order_release);
    host.enqueue([] {});
    host_thread.join();
    root.shutdown_and_wait(true);
}

namespace {
// Resumed by a plain post to the host queue, as dispatchMain posts to the Qt main thread.
struct host_post_awaitable {
    host_queue* host;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) const {
        host->enqueue([h] { h.resume(); });
    }
    void await_resume() const noexcept {}
};

affine::affine_task<void, affine::main_thread_executor> wait_for_host_post(host_queue& host) {
    co_await worker_awaitable{};
    co_await host_post_awaitable{&host};
}
} // namespace

TEST_CASE("a joining thread wakes when a plain host-thread callback completes the task") {
    // The task completes outside any callback of the executor, and the host
    // thread must not block on the joining thread while it serves other posts.
    host_queue host;
    std::atomic<bool> stop_host = false;
    std::thread host_thread([&] {
        host.pump_until([&] { return stop_host.load(std::memory_order_acquire); });
    });
    affine::main_thread_executor executor(
        host_thread.get_id(),
        [&](std::function<void()> callback) { host.enqueue(std::move(callback)); });
    auto root = affine::create_root_scope();
    for (int iteration = 0; iteration < 200; ++iteration) {
        auto joined = std::make_shared<std::promise<void>>();
        auto result = joined->get_future();
        std::thread([&, joined] {
            {
                auto task = affine::spawn(wait_for_host_post(host).scheduleOn(executor), root);
                task.wait(true);
            }
            joined->set_value();
        }).detach();
        // On failure the joining thread stays blocked, and the scope
        // terminates when the test unwinds.
        if (result.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
            FAIL("joining thread did not wake in iteration " << iteration);
    }
    stop_host.store(true, std::memory_order_release);
    host.enqueue([] {});
    host_thread.join();
    root.shutdown_and_wait(true);
}

namespace {
// Default-constructed for every task, as vsl::async::MainThreadExecutor is: tasks are spawned without scheduleOn().
struct default_executor {
    static inline host_queue* host = nullptr;
    static inline std::thread::id owner;
    affine::main_thread_executor executor{ owner, [](std::function<void()> callback) { host->enqueue(std::move(callback)); } };

    bool is_current_thread() const noexcept { return executor.is_current_thread(); }
    bool schedule(std::coroutine_handle<> handle) { return executor.schedule(handle); }
    bool schedule_callback(std::function<void()> callback) { return executor.schedule_callback(std::move(callback)); }
    void wake() const noexcept { executor.wake(); }
    void close() noexcept { executor.close(); }
    void drain(bool allow_non_owner = false) { executor.drain(allow_non_owner); }
    template<class Predicate>
    void run_until(Predicate&& done, bool allow_non_owner = false) {
        executor.run_until(std::forward<Predicate>(done), allow_non_owner);
    }
};

affine::affine_task<void, default_executor> two_worker_hops_on_default_executor() {
    co_await worker_awaitable{};
    co_await worker_awaitable{};
}
} // namespace

TEST_CASE("a joining thread wakes when the task has a default-constructed executor") {
    host_queue host;
    std::atomic<bool> stop_host = false;
    std::thread host_thread([&] {
        host.pump_until([&] { return stop_host.load(std::memory_order_acquire); });
    });
    default_executor::host = &host;
    default_executor::owner = host_thread.get_id();
    auto root = affine::create_root_scope();

    for (int iteration = 0; iteration < 2000; ++iteration) {
        auto joined = std::make_shared<std::promise<void>>();
        auto result = joined->get_future();
        std::thread([&, joined] {
            {
                auto task = affine::spawn(two_worker_hops_on_default_executor(), root);
                task.shutdown_and_wait(true);
            }
            joined->set_value();
        }).detach();
        // On failure the joining thread stays blocked, and the scope
        // terminates when the test unwinds.
        if (result.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
            FAIL("joining thread did not wake in iteration " << iteration);
    }

    stop_host.store(true, std::memory_order_release);
    host.enqueue([] {});
    host_thread.join();
    root.shutdown_and_wait(true);
}
