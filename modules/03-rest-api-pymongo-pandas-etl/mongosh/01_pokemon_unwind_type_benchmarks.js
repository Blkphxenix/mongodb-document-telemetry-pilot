// =============================================================================
// Module 03 - MongoDB Aggregation: Unwind Elemental Types & Combat Benchmarks
// Database: api_testing | Collection: pokemon
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   @Blkphxenix
// =============================================================================

const dbRef = db.getSiblingDB("api_testing");
const pokemon = dbRef.pokemon;

// Enforce unique business key on id_poke for idempotent REST API upserts
pokemon.createIndex({ id_poke: 1 }, { unique: true, name: "ux_id_poke" });
pokemon.createIndex({ tipos: 1 }, { name: "ix_multikey_tipos" });

const typeBenchmarks = pokemon.aggregate([
  {
    $addFields: {
      is_dual_type: { $gt: [{ $size: "$tipos" }, 1] }
    }
  },
  { $unwind: "$tipos" },
  {
    $group: {
      _id: "$tipos",
      species_count: { $sum: 1 },
      dual_type_count: {
        $sum: { $cond: ["$is_dual_type", 1, 0] }
      },
      avg_bst: { $avg: "$base_stats.base_stat_total" },
      avg_speed: { $avg: "$base_stats.speed" },
      avg_attack: { $avg: "$base_stats.attack" },
      avg_peso_kg: { $avg: "$peso_kg" },
      avg_altura_m: { $avg: "$altura_m" }
    }
  },
  {
    $project: {
      _id: 0,
      tipo: "$_id",
      species_count: 1,
      dual_type_share_pct: {
        $round: [{ $multiply: [{ $divide: ["$dual_type_count", "$species_count"] }, 100] }, 1]
      },
      avg_bst: { $round: ["$avg_bst", 1] },
      avg_speed: { $round: ["$avg_speed", 1] },
      avg_attack: { $round: ["$avg_attack", 1] },
      avg_peso_kg: { $round: ["$avg_peso_kg", 2] },
      avg_altura_m: { $round: ["$avg_altura_m", 2] }
    }
  },
  { $sort: { avg_bst: -1, species_count: -1 } }
]).toArray();

printjson(typeBenchmarks);
