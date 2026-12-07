// Joins from another thread while the main thread keeps running its queue.
// Either thread may run a step of the joined tasks; the join has to end,
// whoever runs the last one, and the main thread must stay free to serve what
// the joined tasks wait for.

#include "affine/task_scope.hpp"
#include "test_main_queue.hpp"

#include <exec/single_thread_context.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <mutex>
#include <thread>
#include <utility>

using namespace affine;

namespace {

// Completes on the thread that calls the callback it hands to `post`.
template <class Post> struct CallbackSender {
    using sender_concept = stdexec::sender_t;
    using completion_signatures =
        stdexec::completion_signatures<stdexec::set_value_t()>;

    template <class Receiver> struct Operation {
        Post post;
        Receiver receiver;
        void start() noexcept {
            auto callback = std::move(post);
            callback([this] { stdexec::set_value(std::move(receiver)); });
        }
    };
    template <class Receiver>
    auto connect(Receiver receiver) const -> Operation<Receiver> {
        return {post, std::move(receiver)};
    }

    Post post;
};

// A plain post to the main thread that does not go through a task's queue.
auto hostPost(TestMainQueue &queue) {
    auto post = [&queue](std::function<void()> resume) {
        queue.post(std::move(resume));
    };
    return CallbackSender<decltype(post)>{post};
}

// open() resumes the waiting task on the calling thread.
class Gate {
  public:
    auto wait() {
        auto post = [this](std::function<void()> resume) {
            {
                std::lock_guard lock(mutex);
                if (!opened) {
                    waiter = std::move(resume);
                    return;
                }
            }
            resume();
        };
        return CallbackSender<decltype(post)>{post};
    }
    void open() {
        std::function<void()> resume;
        {
            std::lock_guard lock(mutex);
            opened = true;
            resume = std::exchange(waiter, {});
        }
        if (resume)
            resume();
    }

  private:
    std::mutex mutex;
    std::function<void()> waiter;
    bool opened = false;
};

MainActorTask<void> hop(exec::single_thread_context &worker, int &steps) {
    co_await stdexec::schedule(worker.get_scheduler());
    ++steps;
    co_await stdexec::schedule(worker.get_scheduler());
    ++steps;
}

MainActorTask<void> waitForHostPost(exec::single_thread_context &worker,
                                    TestMainQueue &queue, int &steps) {
    co_await stdexec::schedule(worker.get_scheduler());
    ++steps;
    co_await hostPost(queue);
    ++steps;
}

MainActorTask<void> waitForGate(Gate &gate, int &steps) {
    co_await gate.wait();
    ++steps;
}

MainActorTask<void> openGate(exec::single_thread_context &worker, Gate &gate) {
    co_await stdexec::schedule(worker.get_scheduler());
    gate.open();
}

// Runs `join` on another thread `rounds` times while this thread serves the
// main queue.
template <class Join>
void joinWhileMainRuns(const char *what, int rounds, TestMainQueue &queue, Join join) {
    std::atomic<bool> finished = false;
    std::atomic<int> round = 0;
    std::thread watchdog([&] {
        int last = -1;
        auto deadline = std::chrono::steady_clock::now();
        while (!finished) {
            if (int now = round; now != last) {
                last = now;
                deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            }
            if (std::chrono::steady_clock::now() > deadline) {
                std::cout << "FAIL: " << what << " (stuck in round " << last << ")"
                          << std::endl;
                std::_Exit(1); // the blocked threads cannot be unwound
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    });
    std::thread joiner([&] {
        for (; round < rounds; ++round)
            join();
        queue.post([&] { finished = true; });
    });
    while (!finished)
        queue.dispatchOne();
    joiner.join();
    watchdog.join();
    std::cout << "ok:   " << what << std::endl;
}

void expect(bool condition) {
    if (condition)
        return;
    std::cout << "FAIL: a join returned before its tasks had ended" << std::endl;
    std::_Exit(1);
}

} // namespace

int main(int argc, char **argv) {
    const int only = argc > 1 ? std::atoi(argv[1]) : 0;
    TestMainQueue queue;
    exec::single_thread_context worker;
    root_scope scope(
        [&](std::function<void()> callback) { queue.post(std::move(callback)); });

    if (!only || only == 1)
        joinWhileMainRuns("A join ends when the main thread runs the last step", 2000,
                          queue, [&] {
                              int steps = 0;
                              spawn(hop(worker, steps), scope).wait(true);
                              expect(steps == 2);
                          });

    if (!only || only == 2)
        joinWhileMainRuns(
            "A joined task can wait for a plain post to the main thread", 2000, queue,
            [&] {
                int steps = 0;
                spawn(waitForHostPost(worker, queue, steps), scope).wait(true);
                expect(steps == 2);
            });

    if (!only || only == 3)
        joinWhileMainRuns("A joined task can wait for another task on the main thread",
                          2000, queue, [&] {
                              Gate gate;
                              int steps = 0;
                              auto waiting = spawn(waitForGate(gate, steps), scope);
                              auto opening = spawn(openGate(worker, gate), scope);
                              waiting.wait(true);
                              expect(steps == 1);
                              opening.wait(true);
                          });

    if (!only || only == 4)
        joinWhileMainRuns("A joined task can wait for its child on the main thread",
                          2000, queue, [&] {
                              Gate gate;
                              int steps = 0;
                              auto parent = spawn(waitForGate(gate, steps), scope);
                              spawn(openGate(worker, gate), parent);
                              parent.wait(true);
                              expect(steps == 1);
                          });

    scope.close_and_wait();
    queue.drainPosts();
}
