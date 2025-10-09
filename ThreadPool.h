#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>

// 检查是否支持C++14
#if _MSVC_LANG < 201402L && __cplusplus < 201402L
#error "此文件需要编译器支持 C++14 标准"
#endif

//**************** 轻量级线程池 ********************
// 可以自动管理线程数量，使用时只需提交任务，无需手动创建 / 销毁线程或控制并发
// 此线程池是线程安全的，可在多个线程中同时调用submit方法提交任务。


namespace tphsb {

class ThreadPool {
public:
    // 构造函数：指定最大并发线程数
    explicit ThreadPool(size_t threadCount) : m_running(true) {
        // 创建指定数量的工作线程
        for (size_t i = 0; i < threadCount; ++i) {
            m_workers.emplace_back([this] {
                // 工作线程循环：从任务队列取任务执行
                while (m_running) {
                    std::function<void()> task;
                    // 加锁取任务
                    {
                        std::unique_lock<std::mutex> lock(m_mutex);
                        // 等待：要么有任务，要么线程池停止
                        m_cv.wait(lock, [this] { 
                            return !m_running || !m_tasks.empty(); 
                        });
                        // 如果线程池停止且任务队列为空，退出
                        if (!m_running && m_tasks.empty()) break;
                        // 取出任务
                        task = std::move(m_tasks.front());
                        m_tasks.pop();
                    }
                    // 执行任务（解锁后执行，避免任务执行时占用锁）
                    task();
                }
            });
        }
    }

    // 禁止拷贝（线程池不能复制）
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // 析构函数：停止所有线程并等待完成
    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            m_running = false; // 标记线程池停止
        }
        m_cv.notify_all(); // 唤醒所有等待的线程
        // 等待所有工作线程结束
        for (auto& worker : m_workers) {
            worker.join();
        }
    }

    // 提交普通函数/静态成员函数（返回future，可获取结果）
    template<class F, class... Args>
    auto submit(F&& f, Args&&... args) -> std::future<decltype(f(args...))> {
        using ReturnType = decltype(f(args...));
        // 用packaged_task包装任务，获取future
        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );
        std::future<ReturnType> result = task->get_future();
        // 加锁将任务放入队列
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            // 线程池已停止则拒绝提交
            if (!m_running) {
                throw std::runtime_error("submit to stopped ThreadPool");
            }
            m_tasks.emplace([task]() { (*task)(); });
        }
        m_cv.notify_one(); // 唤醒一个等待的线程执行任务
        return result;
    }

    // 提交类非静态成员函数（额外重载，处理this指针）
    template<class C, class F, class... Args>
    auto submit(F&& f, C* obj, Args&&... args) -> std::future<decltype((obj->*f)(args...))> {
        using ReturnType = decltype((obj->*f)(args...));
        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), obj, std::forward<Args>(args)...)
        );
        std::future<ReturnType> result = task->get_future();
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            if (!m_running) {
                throw std::runtime_error("submit to stopped ThreadPool");
            }
            m_tasks.emplace([task]() { (*task)(); });
        }
        m_cv.notify_one();
        return result;
    }

private:
    std::vector<std::thread> m_workers;         // 工作线程
    std::queue<std::function<void()>> m_tasks;  // 任务队列
    std::mutex m_mutex;                         // 保护任务队列的互斥锁
    std::condition_variable m_cv;               // 通知线程有任务
    std::atomic<bool> m_running;                // 线程池是否运行
};



} // namespace tphsb