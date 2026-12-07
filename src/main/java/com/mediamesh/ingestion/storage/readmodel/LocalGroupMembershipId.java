package com.mediamesh.ingestion.storage.readmodel;

import java.io.Serializable;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * Composite primary key for {@link LocalGroupMembershipEntity}.
 */
@Getter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
public class LocalGroupMembershipId implements Serializable {

    private UUID groupId;
    private UUID userId;
}
