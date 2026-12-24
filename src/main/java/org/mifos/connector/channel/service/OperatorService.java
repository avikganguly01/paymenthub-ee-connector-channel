package org.mifos.connector.channel.service;

import io.camunda.zeebe.client.ZeebeClient;
import org.json.JSONException;
import org.json.JSONObject;
import org.springframework.stereotype.Service;

/** What an operator does to a stuck workflow. */
@Service
public class OperatorService {

    private final ZeebeClient zeebeClient;

    public OperatorService(ZeebeClient zeebeClient) {
        this.zeebeClient = zeebeClient;
    }

    /**
     * Sets the job's variables and retries and resolves its incident, from {@code {"incident":{…},"variables":{…}}}.
     */
    public void resolveJob(String request) {
        try {
            JSONObject json = new JSONObject(request);
            JSONObject incident = json.getJSONObject("incident");
            String variables = json.getJSONObject("variables").toString();

            zeebeClient.newSetVariablesCommand(incident.getLong("elementInstanceKey")).variables(variables).send();
            zeebeClient.newUpdateRetriesCommand(incident.getLong("jobKey")).retries(incident.getInt("newRetries")).send();
            zeebeClient.newResolveIncidentCommand(incident.getLong("key")).send();
            return;
        } catch (JSONException e) {
            // not rethrown: org.json quotes the request in its messages, and the exception ends up in the log
        }
        throw new IllegalArgumentException("The job request is incomplete or can't be read; some commands may have been sent");
    }
}
