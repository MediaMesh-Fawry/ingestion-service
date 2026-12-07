package com.mediamesh.ingestion.features.uploads.list;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = "storage.cleanup.enabled=false")
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class ListUploadsIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Test
    void listsCallersActiveUploadsFiltersMembershipAndSupportsGroupFilter() throws Exception {
        UUID callerId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();
        UUID groupA = UUID.randomUUID();
        UUID groupB = UUID.randomUUID();
        UUID revokedGroup = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();

        Instant now = Instant.now();
        Instant futureExpiry = now.plus(2, ChronoUnit.HOURS);
        Instant pastExpiry = now.minus(10, ChronoUnit.MINUTES);

        membershipRepository.upsertActive(groupA, callerId, now, now);
        membershipRepository.upsertActive(groupB, callerId, now, now);
        membershipRepository.upsertActive(groupA, otherUserId, now, now);
        // revokedGroup intentionally has no active membership for callerId

        StorageObjectEntity pendingGroupA = storageObjectRepository.save(uploadEntity(
                callerId, groupA, libraryId, "pending-a.mp4", StorageObjectStatus.PENDING, futureExpiry, now.minusSeconds(30)));
        StorageObjectEntity committingGroupB = storageObjectRepository.save(uploadEntity(
                callerId, groupB, libraryId, "committing-b.mp4", StorageObjectStatus.COMMITTING, futureExpiry, now.minusSeconds(10)));

        // Should be excluded: expired PENDING, COMMITTED, FAILED, other user, and non-member group
        storageObjectRepository.save(uploadEntity(
                callerId, groupA, libraryId, "expired.mp4", StorageObjectStatus.PENDING, pastExpiry, now));
        storageObjectRepository.save(uploadEntity(
                callerId, groupA, libraryId, "committed.mp4", StorageObjectStatus.COMMITTED, futureExpiry, now));
        storageObjectRepository.save(uploadEntity(
                callerId, groupA, libraryId, "failed.mp4", StorageObjectStatus.FAILED, futureExpiry, now));
        storageObjectRepository.save(uploadEntity(
                otherUserId, groupA, libraryId, "other-user.mp4", StorageObjectStatus.PENDING, futureExpiry, now));
        storageObjectRepository.save(uploadEntity(
                callerId, revokedGroup, libraryId, "revoked-group.mp4", StorageObjectStatus.PENDING, futureExpiry, now));

        // Unfiltered list returns caller's active uploads ordered newest first (committingGroupB, then pendingGroupA)
        mockMvc.perform(get("/api/v1/uploads")
                        .header(IdentityHeaderResolver.USER_ID_HEADER, callerId.toString()))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, containsString("no-store")))
                .andExpect(jsonPath("$.uploads.length()").value(2))
                .andExpect(jsonPath("$.uploads[0].uploadId").value(committingGroupB.getUploadId().toString()))
                .andExpect(jsonPath("$.uploads[0].fileName").value("committing-b.mp4"))
                .andExpect(jsonPath("$.uploads[0].status").value("PROCESSING"))
                .andExpect(jsonPath("$.uploads[1].uploadId").value(pendingGroupA.getUploadId().toString()))
                .andExpect(jsonPath("$.uploads[1].fileName").value("pending-a.mp4"))
                .andExpect(jsonPath("$.uploads[1].status").value("UPLOADING"));

        // Filtered by groupA returns only pendingGroupA
        mockMvc.perform(get("/api/v1/uploads")
                        .param("groupId", groupA.toString())
                        .header(IdentityHeaderResolver.USER_ID_HEADER, callerId.toString()))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, containsString("no-store")))
                .andExpect(jsonPath("$.uploads.length()").value(1))
                .andExpect(jsonPath("$.uploads[0].uploadId").value(pendingGroupA.getUploadId().toString()))
                .andExpect(jsonPath("$.uploads[0].groupId").value(groupA.toString()));

        // Filtered by revokedGroup returns 403 FORBIDDEN
        mockMvc.perform(get("/api/v1/uploads")
                        .param("groupId", revokedGroup.toString())
                        .header(IdentityHeaderResolver.USER_ID_HEADER, callerId.toString()))
                .andExpect(status().isForbidden());
    }

    private static StorageObjectEntity uploadEntity(
            UUID userId,
            UUID groupId,
            UUID libraryId,
            String fileName,
            StorageObjectStatus status,
            Instant expiresAt,
            Instant createdAt) {
        UUID uploadId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(libraryId)
                .userId(userId)
                .fileName(fileName)
                .bucket("mediamesh-raw")
                .objectKey("raw/" + groupId + "/" + mediaId)
                .providerUploadId("provider-" + uploadId)
                .status(status)
                .declaredSize(8_388_608L)
                .actualSize(status == StorageObjectStatus.COMMITTED ? 8_388_608L : null)
                .partSize(8_388_608L)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(expiresAt)
                .createdAt(createdAt)
                .updatedAt(createdAt)
                .build();
    }
}
