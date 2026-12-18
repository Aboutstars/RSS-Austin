package com.rssaustin.push.cron.service;

/** Business port implemented by the management module; exceptions mark the XXL execution as failed. */
public interface TemplateDispatchService {
    void dispatch(long templateId);
    default void dispatch(long templateId, String runKey) { dispatch(templateId); }
    void releaseDeferred();
}
