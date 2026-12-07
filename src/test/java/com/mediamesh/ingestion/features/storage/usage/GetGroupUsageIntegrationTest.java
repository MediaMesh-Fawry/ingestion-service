package com.mediamesh.ingestion.features.storage.usage;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaEntity;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = "storage.cleanup.enabled=false")
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class GetGroupUsageIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private GroupStorageQuotaRepository quotaRepository;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Test
    void authorizesMembershipAndReturnsQuotaAndPerUploaderBreakdown() throws Exception {
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        UUID userA = UUID.randomUUID();
        UUID userB = UUID.randomUUID();
        UUID outsider = UUID.randomUUID();
        Instant now = Instant.now();

        membershipRepository.upsertActive(groupId, userA, now, now);
        membershipRepository.upsertActive(groupId, userB, now, now);

        quotaRepository.save(GroupStorageQuotaEntity.builder()
                .groupId(groupId)
                .quotaBytes(10_000L)
                .rawUsedBytes(3_500L)
                .processedUsedBytes(900L)
                .reservedBytes(1_500L)
                .updatedAt(now)
                .build());

        // Committed objects for userA (2 objects) and userB (1 object)
        storageObjectRepository.save(committedObject(groupId, libraryId, userA, 2_000L, 500L, now));
        storageObjectRepository.save(committedObject(groupId, libraryId, userA, 500L, 100L, now));
        storageObjectRepository.save(committedObject(groupId, libraryId, userB, 1_000L, 300L, now));
        // Non-committed object (PENDING) should not be included in per-uploader committed breakdown
        storageObjectRepository.save(pendingObject(groupId, libraryId, userB, 1_500L, now));

        // Non-member -> 403
        mockMvc.perform(get("/api/v1/storage/groups/{groupId}/usage", groupId)
                        .header(IdentityHeaderResolver.USER_ID_HEADER, outsider.toString()))
                .andExpect(status().isForbidden());

        // Active member -> 200 with counters + per-uploader breakdown sorted by rawBytes DESC
        mockMvc.perform(get("/api/v1/storage/groups/{groupId}/usage", groupId)
                        .header(IdentityHeaderResolver.USER_ID_HEADER, userA.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.groupId").value(groupId.toString()))
                .andExpect(jsonPath("$.quotaBytes").value(10_000L))
                .andExpect(jsonPath("$.rawUsedBytes").value(3_500L))
                .andExpect(jsonPath("$.processedUsedBytes").value(900L))
                .andExpect(jsonPath("$.reservedBytes").value(1_500L))
                .andExpect(jsonPath("$.remainingBytes").value(5_000L))
                .andExpect(jsonPath("$.uploaders.length()").value(2))
                .andExpect(jsonPath("$.uploaders[0].userId").value(userA.toString()))
                .andExpect(jsonPath("$.uploaders[0].rawBytes").value(2_500L))
                .andExpect(jsonPath("$.uploaders[0].processedBytes").value(600L))
                .andExpect(jsonPath("$.uploaders[0].objectCount").value(2))
                .andExpect(jsonPath("$.uploaders[1].userId").value(userB.toString()))
                .andExpect(jsonPath("$.uploaders[1].rawBytes").value(1_000L))
                .andExpect(jsonPath("$.uploaders[1].processedBytes").value(300L))
                .andExpect(jsonPath("$.uploaders[1].objectCount").value(1));
    }

    private static StorageObjectEntity committedObject(
            UUID groupId, UUID libraryId, UUID userId, long actualSize, long processedSize, Instant now) {
        UUID uploadId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(libraryId)
                .userId(userId)
                .fileName("clip.mp4")
                .bucket("mediamesh-raw")
                .objectKey("raw/" + groupId + "/" + mediaId)
                .status(StorageObjectStatus.COMMITTED)
                .declaredSize(actualSize)
                .actualSize(actualSize)
                .processedSizeBytes(processedSize)
                .partSize(actualSize)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(now.plusSeconds(3600))
                .createdAt(now)
                .updatedAt(now)
                .build();
    }

    private static StorageObjectEntity pendingObject(
            UUID groupId, UUID libraryId, UUID userId, long declaredSize, Instant now) {
        UUID uploadId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(libraryId)
                .userId(userId)
                .fileName("pending.mp4")
                .bucket("mediamesh-raw")
                .objectKey("raw/" + groupId + "/" + mediaId)
                .status(StorageObjectStatus.PENDING)
                .declaredSize(declaredSize)
                .partSize(declaredSize)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(now.plusSeconds(3600))
                .createdAt(now)
                .updatedAt(now)
                .build();
    }
}
