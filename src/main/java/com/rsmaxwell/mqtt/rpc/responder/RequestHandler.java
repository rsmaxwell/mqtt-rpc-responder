package com.rsmaxwell.mqtt.rpc.responder;

import java.util.List;
import java.util.Map;

import org.eclipse.paho.mqttv5.common.packet.UserProperty;

import com.rsmaxwell.mqtt.rpc.common.Response;

public abstract class RequestHandler {

	/**
	 * The log group for health-check handlers (0082-DEF). Their request summaries are written
	 * to the logger {@code com.rsmaxwell.mqtt.rpc.responder.group.healthCheck}, so an
	 * application can hold that logger at WARN and still see failed checks.
	 */
	public static final String HEALTH_CHECK_GROUP = "healthCheck";

	public abstract Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) throws Exception;

	/**
	 * The log group this handler's request summaries belong to, or {@code null} for the
	 * usual {@link MessageHandler} logger (0082-DEF). A group name is a plain identifier
	 * (a letter, then letters, digits or '_', at most 64 characters); summaries are written
	 * to the logger {@link MessageHandler#GROUP_LOGGER_PREFIX} + group.
	 */
	public String getLogGroup() {
		return null;
	}
}
