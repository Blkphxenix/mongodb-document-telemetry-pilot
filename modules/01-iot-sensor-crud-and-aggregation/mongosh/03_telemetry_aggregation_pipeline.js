// =============================================================================
// Module 01 - Step 3: Multi-Stage IoT Telemetry Aggregation Pipeline ($facet)
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   @Blkphxenix
// =============================================================================

const dbRef = db.getSiblingDB("telemetry_pilot");

const telemetryRollup = dbRef.sensores_datos.aggregate([
  {
    $match: {
      unidad: { $exists: true, $ne: null }
    }
  },
  {
    $addFields: {
      is_thermal_anomaly: {
        $and: [
          { $eq: ["$tipo", "Temperatura"] },
          { $gt: ["$valor", 30] }
        ]
      },
      has_geo_coords: {
        $gt: [{ $size: { $ifNull: ["$ubicacion.coordenadas", []] } }, 0]
      }
    }
  },
  {
    $facet: {
      by_city_and_type: [
        {
          $group: {
            _id: { ciudad: "$ubicacion.ciudad", tipo: "$tipo" },
            readings_count: { $sum: 1 },
            mean_value: { $avg: "$valor" },
            min_value: { $min: "$valor" },
            max_value: { $max: "$valor" },
            thermal_anomalies: {
              $sum: { $cond: ["$is_thermal_anomaly", 1, 0] }
            },
            geo_tagged_docs: {
              $sum: { $cond: ["$has_geo_coords", 1, 0] }
            }
          }
        },
        {
          $project: {
            _id: 0,
            ciudad: "$_id.ciudad",
            tipo: "$_id.tipo",
            readings_count: 1,
            mean_value: { $round: ["$mean_value", 2] },
            min_value: { $round: ["$min_value", 2] },
            max_value: { $round: ["$max_value", 2] },
            thermal_anomalies: 1,
            geo_tagged_docs: 1
          }
        },
        { $sort: { ciudad: 1, tipo: 1 } }
      ],
      tag_distribution: [
        { $unwind: "$tags" },
        {
          $group: {
            _id: "$tags",
            document_count: { $sum: 1 }
          }
        },
        { $sort: { document_count: -1, _id: 1 } }
      ],
      historical_subdoc_stats: [
        { $match: { "registros_historicos.0": { $exists: true } } },
        { $unwind: "$registros_historicos" },
        {
          $group: {
            _id: "$tipo",
            historical_samples: { $sum: 1 },
            avg_historical_value: { $avg: "$registros_historicos.valor" }
          }
        },
        {
          $project: {
            _id: 0,
            tipo: "$_id",
            historical_samples: 1,
            avg_historical_value: { $round: ["$avg_historical_value", 2] }
          }
        }
      ]
    }
  }
]).toArray();

printjson(telemetryRollup);
