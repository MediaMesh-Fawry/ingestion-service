package com.mediamesh.ingestion.features.uploads;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import com.mediamesh.ingestion.storage.verification.Crc32cTestHelper;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class UploadAuthorizationIntegrationTest {

    private static final long MIB = 1024L * 1024L;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @Autowired
    private DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;

    @Test
    void initFailsClosedWith403ForUnauthorizedRemovedDeletedOrCrossGroupTargets() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupA = UUID.randomUUID();
        UUID groupB = UUID.randomUUID();
        UUID libraryInA = UUID.randomUUID();
        UUID libraryInB = UUID.randomUUID();
        UUID deletedLibraryInA = UUID.randomUUID();
        UUID tombstonedGroup = UUID.randomUUID();
        UUID libraryInTombstonedGroup = UUID.randomUUID();

        Instant t1 = Instant.parse("2026-12-06T10:00:00Z");
        Instant t2 = Instant.parse("2026-12-06T11:00:00Z");

        membershipRepository.upsertActive(groupA, userId, t1, t1);
        membershipRepository.upsertActive(tombstonedGroup, userId, t1, t1);
        libraryRepository.upsertActive(libraryInA, groupA, t1, t1);
        libraryRepository.upsertActive(libraryInB, groupB, t1, t1);
        libraryRepository.upsertDeleted(deletedLibraryInA, groupA, t1, t1);
        libraryRepository.upsertActive(libraryInTombstonedGroup, tombstonedGroup, t1, t1);
        deletedGroupTombstoneRepository.insertIgnore(tombstonedGroup);

        // Unknown group / non-member -> 403
        assertInitForbidden(userId, groupB, libraryInB);
        // Unknown library -> 403
        assertInitForbidden(userId, groupA, UUID.randomUUID());
        // Cross-group library -> 403
        assertInitForbidden(userId, groupA, libraryInB);
        // Deleted library -> 403
        assertInitForbidden(userId, groupA, deletedLibraryInA);
        // Tombstoned group -> 403
        assertInitForbidden(userId, tombstonedGroup, libraryInTombstonedGroup);

        // Removed member -> 403
        membershipRepository.upsertRemoved(groupA, userId, t2, t2);
        assertInitForbidden(userId, groupA, libraryInA);
    }

    @Test
    void activeMemberRemovalBlocksPresignPartsAndCompleteWith403() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        Instant t1 = Instant.parse("2026-12-06T10:00:00Z");

        membershipRepository.upsertActive(groupId, userId, t1, t1);
        libraryRepository.upsertActive(libraryId, groupId, t1, t1);

        MvcResult initResult = mockMvc.perform(post("/api/v1/uploads/init")
                .header(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, UUID.randomUUID().toString())
                .header(IdentityHeaderResolver.USER_ID_HEADER, userId.toString())
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {
                          "groupId": "%s",
                          "libraryId": "%s",
                          "fileName": "video.mp4",
                          "contentType": "video/mp4",
                          "fileSizeBytes": %d
                        }
                        """.formatted(groupId, libraryId, 4L * MIB)))
                .andExpect(status().isCreated())
                .andReturn();

        String uploadId = objectMapper.readTree(initResult.getResponse().getContentAsString())
                .get("uploadId").asString();

        // Remove member mid-upload
        Instant t2 = Instant.parse("2026-12-06T11:00:00Z");
        membershipRepository.upsertRemoved(groupId, userId, t2, t2);

        String crc = Crc32cTestHelper.computeBase64(new byte[] {1, 2, 3, 4});

        mockMvc.perform(post("/api/v1/uploads/{uploadId}/parts/presign", uploadId)
                .header(IdentityHeaderResolver.USER_ID_HEADER, userId.toString())
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"parts":[{"partNumber":1,"crc32c":"%s"}]}
                        """.formatted(crc)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("FORBIDDEN"));

        mockMvc.perform(get("/api/v1/uploads/{uploadId}/parts", uploadId)
                .header(IdentityHeaderResolver.USER_ID_HEADER, userId.toString()))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("FORBIDDEN"));

        mockMvc.perform(post("/api/v1/uploads/{uploadId}/complete", uploadId)
                .header(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, UUID.randomUUID().toString())
                .header(IdentityHeaderResolver.USER_ID_HEADER, userId.toString())
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"expectedChecksum":"%s"}
                        """.formatted(crc)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("FORBIDDEN"));
    }

    private void assertInitForbidden(UUID userId, UUID groupId, UUID libraryId) throws Exception {
        mockMvc.perform(post("/api/v1/uploads/init")
                .header(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, UUID.randomUUID().toString())
                .header(IdentityHeaderResolver.USER_ID_HEADER, userId.toString())
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {
                          "groupId": "%s",
                          "libraryId": "%s",
                          "fileName": "video.mp4",
                          "contentType": "video/mp4",
                          "fileSizeBytes": %d
                        }
                        """.formatted(groupId, libraryId, 4L * MIB)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("FORBIDDEN"));
    }
}
