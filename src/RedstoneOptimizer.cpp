#include "RedstoneOptimizer.h"
#include <ll/api/chrono/GameChrono.h>
#include <ll/api/coro/CoroTask.h>
#include <ll/api/io/LoggerRegistry.h>
#include <ll/api/memory/Hook.h>
#include <ll/api/mod/RegisterHelper.h>
#include <ll/api/thread/ServerThreadExecutor.h>
#include <mc/world/redstone/circuit/CircuitSceneGraph.h>
#include <mc/world/redstone/circuit/components/BaseCircuitComponent.h>
#include <mc/world/redstone/circuit/components/CircuitComponentList.h>
#include <mc/world/redstone/circuit/components/ConsumerComponent.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <shared_mutex>
#include <unordered_map>

namespace redstone_optimizer {

static Config                      config;
static std::shared_ptr<ll::io::Logger> log;

// 扁平缓存：key 是 ConsumerComponent 的地址，value 是「上次输入指纹 + 上次输出强度」。
// 元件被移除时由 CircuitSceneGraph::remove 的 hook 负责擦除，避免地址复用后命中脏数据。
static std::unordered_map<void*, CacheEntry> cacheMap;
static std::shared_mutex                     cacheMapMutex;

static bool hookInstalled    = false;
static bool debugTaskRunning = false;

static std::atomic<size_t> cacheHitCount{0};
static std::atomic<size_t> cacheMissCount{0};
static std::atomic<size_t> cacheSkipCount{0};

thread_local int      evaluateDepth      = 0;
constexpr int         MAX_EVALUATE_DEPTH = 512;

Config& getConfig() { return config; }

void clearCache() {
    std::unique_lock lock(cacheMapMutex);
    cacheMap.clear();
}

bool loadConfig() {
    auto path = PluginImpl::getInstance().getSelf().getConfigDir() / "config.json";
    return ll::config::loadConfig(config, path);
}

bool saveConfig() {
    auto path = PluginImpl::getInstance().getSelf().getConfigDir() / "config.json";
    return ll::config::saveConfig(config, path);
}

ll::io::Logger& logger() {
    if (!log) {
        log = ll::io::LoggerRegistry::getInstance().getOrCreate("RedstoneOptimizer");
    }
    return *log;
}

static uint64_t computeInputHash(ConsumerComponent* comp) {
    if (!comp) return 0;

    auto* sources = comp->mSources.operator->();
    if (!sources) return 0;

    uint64_t hash = 0;
    for (const auto& item : sources->mComponents) {
        BaseCircuitComponent* source = item.mComponent;
        if (!source) continue;

        int strength = source->getStrength();
        hash         = hash * 131 + static_cast<uint64_t>(strength);
        hash         = hash * 131 + static_cast<uint64_t>(item.mDampening);
        hash         = hash * 131 + (item.mDirectlyPowered ? 1ULL : 0ULL);
        hash         = hash * 131 + static_cast<uint64_t>(item.mDirection);
        hash         = hash * 131 + static_cast<uint64_t>(item.mData);
    }
    return hash;
}

static void startDebugTask() {
    if (debugTaskRunning) return;
    debugTaskRunning = true;

    ll::coro::keepThis([]() -> ll::coro::CoroTask<> {
        while (debugTaskRunning) {
            co_await std::chrono::seconds(5);
            ll::thread::ServerThreadExecutor::getDefault().execute([] {
                if (!config.debug) return;
                size_t total   = cacheHitCount.load() + cacheMissCount.load();
                double hitRate = total > 0 ? (100.0 * cacheHitCount.load() / total) : 0.0;
                logger().info(
                    "Cache stats: hits={}, misses={}, skip={}, size={}, hitRate={:.1f}%",
                    cacheHitCount.load(),
                    cacheMissCount.load(),
                    cacheSkipCount.load(),
                    cacheMap.size(),
                    hitRate
                );
            });
        }
        debugTaskRunning = false;
    }).launch(ll::thread::ServerThreadExecutor::getDefault());
}

static void stopDebugTask() { debugTaskRunning = false; }

} // namespace redstone_optimizer

// ====================== Hooks ======================

// 核心 hook：红石求值结果缓存。
// 26.60 里 ConsumerComponent::$evaluate(CircuitSystem&, BlockPos const&) 仍是 MCAPI 导出，
// 这个才是本插件 90% 的收益来源。
LL_TYPE_INSTANCE_HOOK(
    ConsumerComponentEvaluateHook,
    ll::memory::HookPriority::Normal,
    ConsumerComponent,
    &ConsumerComponent::$evaluate,
    bool,
    CircuitSystem& system,
    BlockPos const& pos
) {
    using namespace redstone_optimizer;

    ++evaluateDepth;
    if (evaluateDepth > MAX_EVALUATE_DEPTH || !config.enabled) {
        if (config.enabled) ++cacheSkipCount;
        bool result = origin(system, pos);
        --evaluateDepth;
        return result;
    }

    uint64_t currentHash = computeInputHash(this);
    void*    key         = this;

    // 读缓存（共享锁）
    {
        std::shared_lock lock(cacheMapMutex);
        auto             it = cacheMap.find(key);
        if (it != cacheMap.end() && it->second.inputHash == currentHash) {
            int oldStrength    = this->getStrength();
            int cachedStrength = it->second.lastOutputStrength;
            ++cacheHitCount;
            --evaluateDepth;
            if (oldStrength != cachedStrength) {
                this->setStrength(cachedStrength);
                return true;
            }
            return false;
        }
    }

    bool result = origin(system, pos);

    // 写缓存（独占锁）
    {
        std::unique_lock lock(cacheMapMutex);
        cacheMap[key] = CacheEntry{
            .inputHash          = currentHash,
            .lastOutputStrength = this->getStrength()
        };
        if (static_cast<int>(cacheMap.size()) > config.maxCacheEntries) {
            cacheMap.clear();
            logger().warn("Cache exceeded maxCacheEntries({}), cleared", config.maxCacheEntries);
        }
    }

    ++cacheMissCount;
    --evaluateDepth;
    return result;
}

// 26.60：CircuitSceneGraph::removeComponent(BlockPos const&) 已被
// remove(BlockPos const& pos, BaseCircuitComponent* component) 取代，
// 多出来的 component 参数正好就是缓存 key，比旧版去 mAllComponents 里反查更准。
LL_TYPE_INSTANCE_HOOK(
    CircuitSceneGraphRemoveHook,
    ll::memory::HookPriority::Normal,
    CircuitSceneGraph,
    &CircuitSceneGraph::remove,
    void,
    BlockPos const&        pos,
    BaseCircuitComponent*  component
) {
    origin(pos, component);

    if (!redstone_optimizer::config.enabled || !component) return;

    std::unique_lock lock(redstone_optimizer::cacheMapMutex);
    redstone_optimizer::cacheMap.erase(static_cast<void*>(component));
}

namespace redstone_optimizer {

PluginImpl& PluginImpl::getInstance() {
    static PluginImpl instance;
    return instance;
}

bool PluginImpl::load() {
    std::filesystem::create_directories(getSelf().getConfigDir());
    if (!loadConfig()) {
        logger().warn("Failed to load config, using default values and saving");
        saveConfig();
    }
    logger().info(
        "Loaded. enabled={}, debug={}, maxCacheEntries={}",
        config.enabled,
        config.debug,
        config.maxCacheEntries
    );
    return true;
}

bool PluginImpl::enable() {
    if (!hookInstalled) {
        hookInstalled = true;

        if (ConsumerComponentEvaluateHook::hook()) {
            logger().info("Hook installed: ConsumerComponent::$evaluate");
        } else {
            logger().error("Failed to hook ConsumerComponent::$evaluate");
            hookInstalled = false;
        }

        if (CircuitSceneGraphRemoveHook::hook()) {
            logger().info("Hook installed: CircuitSceneGraph::remove");
        } else {
            logger().error(
                "Failed to hook CircuitSceneGraph::remove —— 缓存将无法随元件移除而清理，已自动关闭本插件"
            );
            // 没有 remove hook，缓存会在元件地址被复用时命中脏数据，宁可不开。
            ConsumerComponentEvaluateHook::unhook();
            hookInstalled = false;
        }
    }
    if (hookInstalled && config.debug) startDebugTask();
    logger().info("Plugin enabled");
    return true;
}

bool PluginImpl::disable() {
    stopDebugTask();
    if (hookInstalled) {
        ConsumerComponentEvaluateHook::unhook();
        CircuitSceneGraphRemoveHook::unhook();
        hookInstalled = false;
        clearCache();
        cacheHitCount  = 0;
        cacheMissCount = 0;
        cacheSkipCount = 0;
    }
    logger().info("Plugin disabled");
    return true;
}

} // namespace redstone_optimizer

LL_REGISTER_MOD(redstone_optimizer::PluginImpl, redstone_optimizer::PluginImpl::getInstance());
