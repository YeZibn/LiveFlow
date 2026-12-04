package com.liveflow.core.profile.service;

import java.util.Optional;

/** 缓存账号当前的对外显示名（昵称或原拼写登录用户名），供弹幕写入热路径复用。 */
public interface UserDisplayNameCache {

    /** 不执行任何缓存读写的空实现，用于单元测试或旁路降级。 */
    UserDisplayNameCache NOOP = new UserDisplayNameCache() {
        @Override
        public Optional<String> find(long userId) {
            return Optional.empty();
        }

        @Override
        public void put(long userId, String displayName) {}

        @Override
        public void evict(long userId) {}
    };

    /**
     * 读取缓存的账号显示名。
     * @param userId 内部账号 ID
     * @return 命中时返回非空显示名，未命中或缓存异常时返回空
     */
    Optional<String> find(long userId);

    /**
     * 写入或刷新账号显示名缓存。
     * @param userId 内部账号 ID
     * @param displayName 已规范化的显示名
     */
    void put(long userId, String displayName);

    /**
     * 失效账号显示名缓存。
     * @param userId 内部账号 ID
     */
    void evict(long userId);
}
