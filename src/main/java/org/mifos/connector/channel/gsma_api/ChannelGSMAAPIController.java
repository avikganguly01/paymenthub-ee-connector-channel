package org.mifos.connector.channel.gsma_api;

import jakarta.servlet.http.HttpServletResponse;

public class ChannelGSMAAPIController implements GSMAAPI {

    @Override
    public String gsma(HttpServletResponse response) {
        return "It Works!";
    }
}
