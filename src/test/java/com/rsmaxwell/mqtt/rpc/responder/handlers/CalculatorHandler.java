package com.rsmaxwell.mqtt.rpc.responder.handlers;

import java.util.List;
import java.util.Map;

import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.rsmaxwell.mqtt.rpc.common.Response;
import com.rsmaxwell.mqtt.rpc.common.Reasons;
import com.rsmaxwell.mqtt.rpc.common.Status;
import com.rsmaxwell.mqtt.rpc.exceptions.RpcStatusException;
import com.rsmaxwell.mqtt.rpc.common.Utilities;
import com.rsmaxwell.mqtt.rpc.responder.RequestHandler;

public class CalculatorHandler extends RequestHandler {

	private static final Logger logger = LoggerFactory.getLogger(CalculatorHandler.class);

	@Override
	public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) throws Exception {
		logger.trace("Entering method");

		try {
			String operation = Utilities.getString(args, "operation");
			int param1 = Utilities.getInteger(args, "param1");
			int param2 = Utilities.getInteger(args, "param2");

			int value = 0;

			switch (operation) {
			case "add":
				value = param1 + param2;
				break;
			case "mul":
				value = param1 * param2;
				break;
			case "div":
				value = param1 / param2;
				break;
			case "sub":
				value = param1 - param2;
				break;
			default:
				String text = String.format("Unexpected operation: %s", operation);
				logger.info(text);
				throw new Exception(text);
			}

			return Response.success(value);
		} catch (ArithmeticException e) {
			logger.debug(String.format("%s: %s", e.getClass().getSimpleName(), e.getMessage()));
			return Response.refusal(Status.BAD_REQUEST, "arithmeticError");
		} catch (RpcStatusException e) {
			throw e;
		} catch (Exception e) {
			logger.error("Unhandled exception while handling request", e);
			return Response.refusal(Status.BAD_REQUEST, Reasons.ARGUMENT_INVALID, "operation");
		}
	}
}
