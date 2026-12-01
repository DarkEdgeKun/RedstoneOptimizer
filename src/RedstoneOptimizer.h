#pragma once
#include <ll/api/Config.h>
#include <ll/api/io/Logger.h>
#include <ll/api/mod/NativeMod.h>
#include <memory>

namespace redstone_optimizer {

struct CacheEntry {
    uint64_t inputHash;
    int      lastOutputStrength;
};

struct Config {
    // 配置版本。2 = 适配 BDS 26.60 / LeviLamina 26.60.x
    // （CircuitSceneGraph::removeComponent 已被 remove(pos, component) 取代，
    //   ChunkPos(BlockPos) 与 ~ChunkCircuitComponentList 已被内联，不再有导出符号）
    int  version = 2;
    bool enabled = true;
    bool debug   = false;

    // 缓存条数上限。超过上限时整体清空一次（旧版是「只增不减」，长期跑红石服会一直涨）。
    int maxCacheEntries = 20000;
};

Config& getConfig();
bool    loadConfig();
bool    saveConfig();

void clearCache();

ll::io::Logger& logger();

class PluginImpl {
public:
    static PluginImpl& getInstance();

    PluginImpl() : mSelf(*ll::mod::NativeMod::current()) {}

    [[nodiscard]] ll::mod::NativeMod& getSelf() const { return mSelf; }

    bool load();
    bool enable();
    bool disable();

private:
    ll::mod::NativeMod& mSelf;
};

} // namespace redstone_optimizer
