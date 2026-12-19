package org.mifos.connector.channel.interceptor;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

/** A Redis stand-in for the interceptor's calls: SET NX, GET, and its settle and release scripts, on a map. */
public final class RedisStandIn {

    public final Map<String, String> data = new ConcurrentHashMap<>();

    public final RedisTemplate<String, String> template;

    @SuppressWarnings("unchecked")
    public RedisStandIn() {
        template = Mockito.mock(RedisTemplate.class);
        ValueOperations<String, String> values = Mockito.mock(ValueOperations.class);
        Mockito.when(template.opsForValue()).thenReturn(values);
        Mockito.when(values.setIfAbsent(Mockito.anyString(), Mockito.anyString(), Mockito.any(Duration.class)))
                .thenAnswer(call -> data.putIfAbsent(call.getArgument(0), call.getArgument(1)) == null);
        Mockito.when(values.get(Mockito.anyString())).thenAnswer(call -> data.get(call.<String>getArgument(0)));
        // the release script takes the token; the settle script takes the token, the response and the expiry
        Mockito.when(template.execute(Mockito.<RedisScript<Long>>any(), Mockito.anyList(), Mockito.any())).thenAnswer(this::runScript);
        Mockito.when(template.execute(Mockito.<RedisScript<Long>>any(), Mockito.anyList(), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenAnswer(this::runScript);
    }

    private Long runScript(InvocationOnMock call) {
        RedisScript<Long> script = call.getArgument(0);
        String key = call.<List<String>>getArgument(1).get(0);
        Object[] args = call.getArguments();
        if (!args[2].equals(data.get(key))) {
            return 0L;
        }
        if (script.getScriptAsString().contains("'DEL'")) {
            data.remove(key);
        } else {
            data.put(key, (String) args[3]);
        }
        return 1L;
    }
}
