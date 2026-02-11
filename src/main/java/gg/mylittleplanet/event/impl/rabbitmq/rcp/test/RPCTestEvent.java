package gg.mylittleplanet.event.impl.rabbitmq.rcp.test;

import gg.mylittleplanet.event.impl.rabbitmq.rcp.RPCEvent;
import org.jetbrains.annotations.NotNull;

public class RPCTestEvent implements RPCEvent<String> {

    @Override
    public @NotNull String getOriginServerId() {
        return "test_server";
    }

    @Override
    public @NotNull Class<String> getResponseType() {
        return String.class;
    }
}
