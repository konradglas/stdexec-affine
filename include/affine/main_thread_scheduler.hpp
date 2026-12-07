#pragma once

#include <cassert>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stdexec/execution.hpp>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace affine {

// The hook posts the supplied callback to the owner thread. It must not call it
// inline, drop it during normal operation, or throw. Shutdown can leave posts pending.
using Wakeup = std::function<void(std::function<void()>)>;

class MainThreadLoop {
    struct Task {
        Task *next = nullptr;
        void (*execute)(Task *) noexcept = nullptr;
    };

    struct State : std::enable_shared_from_this<State> {
        inline static thread_local State *current = nullptr;
        struct CurrentGuard {
            explicit CurrentGuard(State &state)
                : previous(std::exchange(current, &state)) {}
            ~CurrentGuard() {
                current = previous;
            }
            State *previous;
        };
        explicit State(Wakeup wakeup, std::shared_ptr<State> parent = nullptr)
            : wakeup(std::move(wakeup)),
              owner(parent ? parent->owner : std::this_thread::get_id()),
              parent(std::move(parent)) {}

        ~State() {
            assert(head == nullptr);
        }

        void requireOwner() const {
            if (std::this_thread::get_id() != owner)
                throw std::logic_error(
                    "MainThreadLoop must be pumped on its owner thread");
        }

        void enqueue(Task *task) noexcept {
            bool needsWakeup;
            {
                std::lock_guard lock(mutex);
                assert(!finished && "Do not admit work after scope completion");
                needsWakeup = head == nullptr;
                if (tail)
                    tail->next = task;
                else
                    head = task;
                tail = task;
            }
            if (needsWakeup) {
                condition.notify_all();
                // Waits on an ancestor drain this domain too.
                for (auto *ancestor = parent.get(); ancestor;
                     ancestor = ancestor->parent.get())
                    ancestor->descendantReady();
                // Platform callbacks do not own the loop or pending operations. Each
                // domain posts for itself, so they pump only their own queue.
                wakeup([weak = weak_from_this()] {
                    if (auto state = weak.lock())
                        state->drainQueue();
                });
            }
        }

        void descendantReady() noexcept {
            {
                std::lock_guard lock(mutex);
                childReady = true;
            }
            condition.notify_all();
        }

        bool hasWork() {
            std::lock_guard lock(mutex);
            return head != nullptr || childReady;
        }

        std::vector<std::shared_ptr<State>> childrenWithWork() {
            std::vector<std::shared_ptr<State>> ready;
            std::lock_guard lock(mutex);
            childReady = false;
            std::erase_if(children, [&](const std::weak_ptr<State> &weak) {
                auto child = weak.lock();
                if (!child)
                    return true;
                if (child->hasWork())
                    ready.push_back(std::move(child));
                return false;
            });
            return ready;
        }

        // Runs this queue and every descendant domain's queue, never a sibling's,
        // until all of them are empty.
        std::size_t executeTree() {
            std::size_t count = 0;
            for (;;) {
                std::size_t round = executeReady();
                for (auto &child : childrenWithWork()) {
                    PumpGuard guard(*child, true);
                    round += child->executeTree();
                }
                if (round == 0)
                    return count;
                count += round;
            }
        }

        std::size_t executeReady() {
            std::size_t count = 0;
            for (;;) {
                Task *batch;
                {
                    std::lock_guard lock(mutex);
                    batch = std::exchange(head, nullptr);
                    tail = nullptr;
                }
                if (!batch)
                    return count;
                while (batch) {
                    Task *task = batch;
                    batch = task->next;
                    // Completion is allowed to destroy the operation immediately.
                    task->execute(task);
                    ++count;
                }
            }
        }

        struct PumpGuard {
            explicit PumpGuard(State &state, bool allowNonOwner = false)
                : state(state), execution(state.execution), current(state) {
                if (!allowNonOwner)
                    state.requireOwner();
                if (state.pumping)
                    throw std::logic_error("MainThreadLoop pump is not reentrant");
                state.pumping = true;
            }
            ~PumpGuard() {
                state.pumping = false;
            }
            State &state;
            std::unique_lock<std::recursive_mutex> execution;
            CurrentGuard current;
        };

        std::size_t drainQueue() {
            PumpGuard guard(*this);
            return executeReady();
        }

        void finish() noexcept {
            {
                std::lock_guard lock(mutex);
                finished = true;
            }
            condition.notify_all();
        }

        Wakeup wakeup;
        const std::thread::id owner;
        const std::shared_ptr<State> parent;
        // Serializes the steps of this queue, whichever thread runs them. Held
        // while steps run, never while a thread waits for more.
        std::recursive_mutex execution;
        std::mutex mutex;
        std::condition_variable condition;
        Task *head = nullptr;
        Task *tail = nullptr;
        std::vector<std::weak_ptr<State>> children;
        bool childReady = false; // Some descendant domain has queued work.
        bool finished = false;
        bool pumping = false; // Protected by execution.
    };

    struct WaitReceiver {
        using receiver_concept = stdexec::receiver_t;
        State &state;
        std::exception_ptr &error;
        bool &completed;
        bool &done;

        // The owner may run this while another thread waits. That thread can
        // return and destroy the operation as soon as it sees done, so notify
        // under the lock.
        void finish() noexcept {
            std::lock_guard lock(state.mutex);
            done = true;
            state.condition.notify_all();
        }
        void set_value() noexcept {
            completed = true;
            finish();
        }
        void set_stopped() noexcept {
            finish();
        }
        template <class Error> void set_error(Error errorValue) noexcept {
            if constexpr (std::is_same_v<Error, std::exception_ptr>)
                error = std::move(errorValue);
            else
                error = std::make_exception_ptr(std::move(errorValue));
            finish();
        }
        auto get_env() const noexcept {
            return stdexec::env{};
        }
    };

  public:
    class Scheduler {
      public:
        using scheduler_concept = stdexec::scheduler_t;

        struct Sender {
            using sender_concept = stdexec::sender_t;
            // Infallible: getting back onto the main thread never fails or stops.
            using completion_signatures =
                stdexec::completion_signatures<stdexec::set_value_t()>;

            template <class Receiver> struct Operation : Task {
                Operation(std::shared_ptr<State> state, bool alwaysEnqueue,
                          Receiver receiver)
                    : state(std::move(state)), alwaysEnqueue(alwaysEnqueue),
                      receiver(std::move(receiver)) {
                    this->execute = [](Task *task) noexcept {
                        auto &op = *static_cast<Operation *>(task);
                        stdexec::set_value(std::move(op.receiver));
                    };
                }
                Operation(const Operation &) = delete;
                Operation(Operation &&) = delete;

                void start() noexcept {
                    // Keep State alive even if a consumer completes and deletes us.
                    auto retainedState = state;
                    std::unique_lock execution(retainedState->execution,
                                               std::defer_lock);
                    // If another thread is running this queue's steps, queue
                    // behind them. Waiting for it here could deadlock: the
                    // caller may be a step of another queue that the other
                    // thread is about to run.
                    const bool runInline =
                        !alwaysEnqueue &&
                        (std::this_thread::get_id() == retainedState->owner ||
                         State::current == retainedState.get()) &&
                        execution.try_lock();
                    if (!runInline) {
                        retainedState->enqueue(this);
                        return;
                    }
                    State::CurrentGuard current(*retainedState);
                    {
                        std::lock_guard lock(retainedState->mutex);
                        assert(!retainedState->finished &&
                               "Do not admit work after scope completion");
                    }
                    this->execute(this);
                }

                std::shared_ptr<State> state;
                bool alwaysEnqueue;
                Receiver receiver;
            };

            template <class Receiver>
            auto connect(Receiver receiver) const noexcept -> Operation<Receiver> {
                return {state, alwaysEnqueue, std::move(receiver)};
            }

            struct Environment {
                std::shared_ptr<State> state;
                bool alwaysEnqueue;
                auto query(stdexec::get_completion_scheduler_t<stdexec::set_value_t>)
                    const noexcept -> Scheduler;
            };

            auto get_env() const noexcept -> Environment {
                return {state, alwaysEnqueue};
            }
            std::shared_ptr<State> state;
            bool alwaysEnqueue;
        };

        auto schedule() const noexcept -> Sender {
            return {state, alwaysEnqueue};
        }
        auto query(stdexec::get_forward_progress_guarantee_t) const noexcept {
            return stdexec::forward_progress_guarantee::parallel;
        }
        bool operator==(const Scheduler &) const = default;

      private:
        friend class MainThreadLoop;
        explicit Scheduler(std::shared_ptr<State> state, bool alwaysEnqueue)
            : state(std::move(state)), alwaysEnqueue(alwaysEnqueue) {}
        std::shared_ptr<State> state;
        bool alwaysEnqueue;
    };

    explicit MainThreadLoop(Wakeup wakeup) {
        if (!wakeup)
            throw std::invalid_argument("A main-thread wake-up hook is required");
        state = std::make_shared<State>(std::move(wakeup));
    }
    MainThreadLoop(const MainThreadLoop &) = delete;
    MainThreadLoop &operator=(const MainThreadLoop &) = delete;

    // Inline completion on the owner thread can reenter downstream user code.
    auto get_scheduler() const noexcept -> Scheduler {
        return Scheduler{state, false};
    }
    auto get_enqueue_scheduler() const noexcept -> Scheduler {
        return Scheduler{state, true};
    }
    // Separate continuation queue, same physical owner and platform dispatcher.
    // The returned sender's scheduler retains the domain state in its operation.
    // The domain is a child of this one: waiting here also pumps it,
    // while waiting on the domain pumps only it and its own children. It inherits
    // the owner thread, so it may be created on any thread.
    auto make_domain() const -> std::unique_ptr<MainThreadLoop> {
        return std::unique_ptr<MainThreadLoop>(new MainThreadLoop(state));
    }
    template <class Sender> auto bind(Sender &&sender) const {
        return stdexec::starts_on(get_scheduler(), std::forward<Sender>(sender));
    }
    // Call only after all owned tasks complete; finish is not cancellation.
    void finish() noexcept {
        state->finish();
    }

    // Reusable void-sender wait. allowNonOwnerDrain lets another thread wait
    // and run steps, so that the wait also ends while the owner is blocked. An
    // owner that is not blocked goes on running steps too; they never overlap
    // within a queue, but the caller has to make sure that nothing else on the
    // owner uses the tasks' state.
    template <class Sender>
    bool sync_wait(Sender &&sender, bool allowNonOwnerDrain = false) {
        std::optional<State::PumpGuard> guard;
        guard.emplace(*state, allowNonOwnerDrain);
        {
            std::lock_guard lock(state->mutex);
            if (state->finished)
                throw std::logic_error("MainThreadLoop has already finished");
        }
        std::exception_ptr error;
        bool completed = false;
        bool done = false; // Protected by state->mutex.
        auto operation = stdexec::connect(
            stdexec::continues_on(
                stdexec::starts_on(get_scheduler(), std::forward<Sender>(sender)),
                get_enqueue_scheduler()),
            WaitReceiver{*state, error, completed, done});
        stdexec::start(operation);
        for (;;) {
            state->executeTree();
            // Let the owner run steps while this thread waits.
            guard.reset();
            {
                std::unique_lock lock(state->mutex);
                state->condition.wait(lock, [&] {
                    return done || state->head != nullptr || state->childReady;
                });
                if (done)
                    break;
            }
            guard.emplace(*state, allowNonOwnerDrain);
        }
        if (error)
            std::rethrow_exception(error);
        return completed;
    }

  private:
    explicit MainThreadLoop(std::shared_ptr<State> parent)
        : state(std::make_shared<State>(parent->wakeup, parent)) {
        std::lock_guard lock(parent->mutex);
        parent->children.push_back(state);
    }

    std::shared_ptr<State> state;
};

inline auto MainThreadLoop::Scheduler::Sender::Environment::query(
    stdexec::get_completion_scheduler_t<stdexec::set_value_t>) const noexcept
    -> Scheduler {
    return Scheduler{state, alwaysEnqueue};
}

static_assert(stdexec::scheduler<MainThreadLoop::Scheduler>);

} // namespace affine
