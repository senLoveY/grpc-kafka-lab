package by.bsuir;

import javax.servlet.ServletContext;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.util.Map;

@Path("/messages")
@Produces(MediaType.APPLICATION_JSON)
public final class MessageResource {
    @GET
    public Response messages(@Context ServletContext context) {
        var reader = (MessageReader) context.getAttribute(MessageReader.class.getName());
        if (!reader.ready()) {
            return Response.status(503).entity(Map.of("error", "Ожидается подключение к топику lab-messages")).build();
        }
        return Response.ok(reader.snapshot()).build();
    }
}
