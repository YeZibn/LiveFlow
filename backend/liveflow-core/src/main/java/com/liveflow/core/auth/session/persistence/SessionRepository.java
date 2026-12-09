package com.liveflow.core.auth.session.persistence;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.exception.SessionStorageException;

import java.util.Optional;
import java.util.UUID;

/**
 * 认证会话的共享存储契约。
 *
 * 每个账号只保留一个当前会话，存储实现负责原子替换与条件删除。
 */
public interface SessionRepository {

    /**
     * 将给定会话设置为账号的当前会话。
     *
     * 原有会话存在时，新会话覆盖原有会话。会话字段和绝对过期时间
     * 需要作为一个原子操作写入。
     *
     * @param session 待保存的认证会话
     * @throws SessionStorageException 无法确认存储操作结果
     */
    void replace(LoginSession session);

    /**
     * 根据账号 ID 读取当前会话，不延长会话的绝对截止时间。
     *
     * @param userId 正数账号 ID
     * @return 当前会话不存在时返回空结果
     * @throws SessionStorageException 无法读取或解析会话
     */
    Optional<LoginSession> findCurrent(long userId);

    /**
     * 在目标会话仍是当前会话时删除它。
     *
     * 存储实现需原子地比较会话 ID 和凭证摘要，仅在两者均匹配时删除，
     * 避免旧页面退出时删除新登录的会话。
     *
     * @param userId 会话所属账号 ID
     * @param sessionId 期望删除的会话 ID
     * @param credentialHash 期望删除的凭证摘要
     * @return 删除成功返回 true，目标不匹配或会话不存在返回 false
     * @throws SessionStorageException 无法确认删除结果
     */
    boolean revokeIfCurrent(long userId, UUID sessionId, String credentialHash);
}
