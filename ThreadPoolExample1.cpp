#include <iostream>
#include <chrono>

// 这里是一个使用ThreadPool的例子


// 示例任务：打印信息并休眠1秒
void task(int id) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    std::cout << "Task " << id << " done by thread " 
              << std::this_thread::get_id() << std::endl;
}

int main() {
    // 1. 创建线程池，指定最大并发数为3（最多同时跑3个线程）
    ThreadPool pool(3);

    // 2. 提交10个任务（线程池会自动控制并发，不会超过3个）
    std::vector<std::future<void>> results;
    for (int i = 0; i < 10; ++i) {
        results.emplace_back(pool.submit(task, i));
    }

    // 3. 等待所有任务完成（可选，根据需求）
    for (auto& fut : results) {
        fut.get(); // 阻塞等待任务完成
    }

    std::cout << "All tasks done!" << std::endl;
    return 0;
}




