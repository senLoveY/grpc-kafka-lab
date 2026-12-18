package by.bsuir;

import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;

import javax.ws.rs.ApplicationPath;

@ApplicationPath("/api")
public final class MessageApplication extends ResourceConfig {
    public MessageApplication() {
        register(MessageResource.class);
        register(JacksonFeature.class);
    }
}
