

#include <string>
#include <map>
#include "MongoConnMngr.hpp"
#include "ThreadPool.h"

// 成员函数使用线程池示例。
// 在TKAOS2Service中有实际使用

class CTKAOS2Service 
{
public:
    CTKAOS2Service(void);
    ~CTKAOS2Service(void);

private:
    tphsb::ThreadPool m_threadPool4HttpIDFA;    // 线程池作为成员变量存在



public:

// 使用线程池的函数
DWORD CTKAOS2Service::OnWBSHttpsMsg(const Json::Value& root, std::string& strRsp)
{
    // 所有需要查询mongo的IDFA
    std::vector<std::string> vecIDFA;

    // 用unordered_map存储IDFA与对应的future
    std::unordered_map<std::string, std::future<int>> futures_map;

    // 启动异步任务：向线程池提交任务，查询每个IDFA是否为新设备
    for (const auto& idfa : vecIDFA) {
        // 通过线程池提交任务，获取future
        auto fut = m_threadPool4HttpIDFA.submit(
            &CTKAOS2Service::SearchTargetIDFA,  // 要执行的成员函数
            this,
            BL, PL, idfa                        // 函数参数
        );
        // 存入map
        futures_map.insert(std::make_pair(idfa, std::move(fut)));
    }

    // 收集所有结果并构造返回JSON
    // <IDFA, 是否为新设备>  1: 是, 0: 否, -1: 错误
    Json::Value rspJson;
    for (auto& [idfa, fut] : futures_map) {
        try {
            // 等待2秒超时
            auto status = fut.wait_for(std::chrono::seconds(2));
            if (status == std::future_status::timeout) {
                TKWriteLog("<CTKAOS2Service><ERR> IDFA[%s]查询超时", idfa.c_str());
                rspJson[idfa] = "-1" ;
            }
            else {
                // 获取异步任务结果
                int result = fut.get();
                rspJson[idfa] = std::to_string(result);
            }
        }
        catch (const std::exception& e) {
            // 捕获可能的异常（如线程执行中抛出的异常）
            TKWriteLog("<CTKAOS2Service><ERR> IDFA[%s]获取结果失败：%s", idfa.c_str(), e.what());
            rspJson[idfa] = -1; // 异常情况返回错误码
        }
    }

    // 构造返回消息
    Json::FastWriter fw;
    strRsp = fw.write(rspJson);

    return aos2::OK;
}


// 写入线程池的成员函数
// 向mongodb查询目标IDFA是否为新设备（1:是, 0:否, -1:错误）    
int CTKAOS2Service::SearchTargetIDFA(int BL, int PL, const std::string& strIDFA)
{
    return -1;
}



};

