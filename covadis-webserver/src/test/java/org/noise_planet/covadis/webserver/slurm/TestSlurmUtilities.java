/*
 * NoiseModelling is a library capable of producing noise maps. It can be freely used either for research and
 * education, as well as by experts in a professional use.
 *
 * NoiseModelling is distributed under GPL 3 license. You can read a copy of this License in the file LICENCE
 * provided with this software.
 *
 * Official webpage : http://noise-planet.org/noisemodelling.html
 *  Contact: contact@noise-planet.org
 *
 */

package org.noise_planet.covadis.webserver.slurm;

import org.apache.commons.io.IOUtils;
import org.junit.jupiter.api.Test;
import org.noise_planet.covadis.scripts.Slurm.Noise_level_from_source;

import java.io.FileReader;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class TestSlurmUtilities {
    /**
     * Parsing of the output of the command "scontrol show job xxx"
     */
    @Test
    public void testParseSControl() throws IOException {
        URL url = TestSlurmUtilities.class.getResource("scontrol_output.txt");
        assertNotNull(url);
        try(FileReader reader = new FileReader(url.getFile())) {
            List<String> lines = IOUtils.readLines(reader);
            List<SlurmJobStatus> jobStatusList = SlurmUtilities.parseSlurmStatus(lines);
            assertNotNull(jobStatusList);
            assertEquals(8, jobStatusList.size());
            // sort by jobstatus.taskId
            jobStatusList.sort((a, b) -> Integer.compare(a.taskId, b.taskId));
            assertEquals("RUNNING", jobStatusList.get(0).status);
            assertEquals("COMPLETED", jobStatusList.get(1).status);
            assertEquals("RUNNING", jobStatusList.get(2).status);
        }
    }

    /**
     * Regression test for the parsing of the Skopeo {@code inspect} output used to fetch the remote SHA of the
     * NoiseModelling image. The command output may contain informational log lines before the JSON document, and
     * previously the parsing failed with "Range [-1, 9900) out of bounds for length 9900".
     */
    @Test
    public void testParseSkopeoInspectOutput() throws IOException {
        URL url = TestSlurmUtilities.class.getResource("skopeo_ssh_output.txt");
        assertNotNull(url);
        try (FileReader reader = new FileReader(url.getFile())) {
            List<String> lines = IOUtils.readLines(reader);
            Map<String, String> parsed = Noise_level_from_source.parseSkopeoInspectOutput(lines);
            assertNotNull(parsed);
            assertEquals("sha256:c99219bb96886f9d8e049353f3381c55ad80201cb025cf702fb9ccbc7f5b5937",
                    parsed.get("digest"));
            // The last RepoTag starts with "sha-"
            assertEquals("7aa73fe80c858f173ecf98a63d456b50d49ceb2e", parsed.get("sha"));
        }
    }

    /**
     * The parse must not throw when the output does not contain any JSON object.
     */
    @Test
    public void testParseSkopeoInspectOutputNoJson() {
        Map<String, String> parsed = Noise_level_from_source.parseSkopeoInspectOutput(
                List.of("INFO:    Converting OCI blobs to SIF format", "No JSON here"));
        assertNotNull(parsed);
        assertNull(parsed.get("sha"));
        assertNull(parsed.get("digest"));
    }

    @Test
    public void testParseSlurmArrayTaskJobIds() {
        List<SlurmJobStatus> statuses = SlurmUtilities.parseSlurmStatus(List.of(
                "JobId=123_1 ArrayJobId=123 ArrayTaskId=1 JobState=RUNNING Reason=None",
                "JobId=123_2 ArrayJobId=123 ArrayTaskId=2 JobState=COMPLETED Reason=None"));
        assertEquals(2, statuses.size());
        assertEquals(1, statuses.get(0).taskId);
        assertEquals("RUNNING", statuses.get(0).status);
        assertEquals(2, statuses.get(1).taskId);
        assertEquals("COMPLETED", statuses.get(1).status);
    }

    @Test
    public void testStoppedAndCancelledKnownStatuses() {
        SlurmJobKnownStatus stopped = java.util.Arrays.stream(SlurmSession.SLURM_JOB_KNOWN_STATUSES)
                .filter(s -> s.status.equals("STOPPED")).findFirst().orElse(null);
        assertNotNull(stopped);
        assertFalse(stopped.finished);
        assertTrue(java.util.Arrays.stream(SlurmSession.SLURM_JOB_KNOWN_STATUSES)
                .anyMatch(s -> s.status.equals("CANCELLED") && s.finished && s.error));
    }
}
