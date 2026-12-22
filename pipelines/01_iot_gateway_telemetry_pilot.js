// =============================================================================
// Pilot 01: MongoDB IoT Gateway Telemetry Validation & Aggregation Pipeline
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   Julian E. De La Cruz Charles (@Blkphxenix)
// =============================================================================

const dbRef = db.getSiblingDB("telemetry_pilot");

// 1. Create collection with strict $jsonSchema validation
if (!dbRef.getCollectionNames().includes("sensor_events")) {
  dbRef.createCollection("sensor_events", {
    validator: {
      $jsonSchema: {
        bsonType: "object",
        required: ["gateway_id", "site_code", "recorded_at", "metrics", "status"],
        properties: {
          gateway_id: { bsonType: "string" },
          site_code: { bsonType: "string", enum: ["SDQ-NORTH", "SDQ-EAST", "STI-HUB"] },
          recorded_at: { bsonType: "date" },
          status: { bsonType: "string", enum: ["OK", "WARN", "CRITICAL"] },
          metrics: {
            bsonType: "object",
            required: ["temp_c", "latency_ms"],
            properties: {
              temp_c: { bsonType: ["double", "int"], minimum: -20, maximum: 110 },
              latency_ms: { bsonType: ["double", "int"], minimum: 0 }
            }
          }
        }
      }
    }
  });
}

// 2. ESR (Equality -> Sort -> Range) compound index
dbRef.sensor_events.createIndex(
  { site_code: 1, status: 1, recorded_at: -1 },
  { name: "ix_site_status_recorded_desc" }
);

// 3. Multi-stage Aggregation Pipeline: site health & high-latency alert rate
const siteHealthSummary = dbRef.sensor_events.aggregate([
  {
    $match: {
      recorded_at: { $gte: new Date("2026-12-01T00:00:00Z") }
    }
  },
  {
    $group: {
      _id: "$site_code",
      total_events: { $sum: 1 },
      critical_events: {
        $sum: { $cond: [{ $eq: ["$status", "CRITICAL"] }, 1, 0] }
      },
      avg_temp_c: { $avg: "$metrics.temp_c" },
      avg_latency_ms: { $avg: "$metrics.latency_ms" },
      max_latency_ms: { $max: "$metrics.latency_ms" }
    }
  },
  {
    $project: {
      _id: 0,
      site_code: "$_id",
      total_events: 1,
      critical_events: 1,
      critical_rate_pct: {
        $round: [
          { $multiply: [{ $divide: ["$critical_events", "$total_events"] }, 100] },
          2
        ]
      },
      avg_temp_c: { $round: ["$avg_temp_c", 2] },
      avg_latency_ms: { $round: ["$avg_latency_ms", 2] },
      max_latency_ms: 1
    }
  },
  { $sort: { critical_rate_pct: -1 } }
]).toArray();

printjson(siteHealthSummary);
