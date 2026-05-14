package io.github.hectorvent.floci.services.rds.model;

import io.quarkus.runtime.annotations.RegisterForReflection;

@RegisterForReflection
public class ClusterMember {

    private String dbInstanceIdentifier;
    private int promotionTier;
    private DbInstanceRole role;

    public ClusterMember() {}

    public ClusterMember(String dbInstanceIdentifier, int promotionTier, DbInstanceRole role) {
        this.dbInstanceIdentifier = dbInstanceIdentifier;
        this.promotionTier = promotionTier;
        this.role = role;
    }

    public String getDbInstanceIdentifier() { return dbInstanceIdentifier; }
    public void setDbInstanceIdentifier(String dbInstanceIdentifier) { this.dbInstanceIdentifier = dbInstanceIdentifier; }

    public int getPromotionTier() { return promotionTier; }
    public void setPromotionTier(int promotionTier) { this.promotionTier = promotionTier; }

    public DbInstanceRole getRole() { return role; }
    public void setRole(DbInstanceRole role) { this.role = role; }

    public boolean isWriter() { return role == DbInstanceRole.WRITER; }
}
