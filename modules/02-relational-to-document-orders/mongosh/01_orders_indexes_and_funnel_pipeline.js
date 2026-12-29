// =============================================================================
// Module 02 - Step 2: Compound Indexes, Order Funnel & Fulfillment SLA Pipeline
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   @Blkphxenix
// =============================================================================

const dbRef = db.getSiblingDB("bikestore_nosql");
const orders = dbRef.facturas_ordenes;

// 1. Compound operational indexes
orders.createIndex(
  { order_status: 1, store_id: 1, order_date: -1 },
  { name: "ix_status_store_orderdate" }
);
orders.createIndex(
  { store_id: 1, shipped_date: 1 },
  { name: "ix_store_shippeddate" }
);
orders.createIndex(
  { order_id: 1 },
  { unique: true, name: "ux_order_id" }
);

// 2. Typed BSON filter verification: int(3) vs string("3")
const rejectedTypedCount = orders.countDocuments({ order_status: 3 });
const rejectedStringMismatchCount = orders.countDocuments({ order_status: "3" });

// 3. Multi-stage $facet pipeline: status funnel, store SLA breach & category mix
const orderAnalytics = orders.aggregate([
  {
    $addFields: {
      is_shipped: {
        $and: [
          { $ne: [{ $ifNull: ["$shipped_date", null] }, null] },
          { $gt: [{ $strLenCP: { $ifNull: ["$shipped_date", ""] } }, 0] }
        ]
      },
      is_late_shipment: {
        $and: [
          { $ne: [{ $ifNull: ["$shipped_date", null] }, null] },
          { $gt: ["$shipped_date", "$required_date"] }
        ]
      }
    }
  },
  {
    $facet: {
      status_funnel: [
        {
          $group: {
            _id: "$order_status",
            orders_count: { $sum: 1 },
            net_revenue_usd: { $sum: "$order_net_usd" }
          }
        },
        { $sort: { _id: 1 } }
      ],
      store_fulfillment_sla: [
        {
          $group: {
            _id: "$store_id",
            total_orders: { $sum: 1 },
            completed_orders: {
              $sum: { $cond: [{ $eq: ["$order_status", 4] }, 1, 0] }
            },
            rejected_orders: {
              $sum: { $cond: [{ $eq: ["$order_status", 3] }, 1, 0] }
            },
            shipped_orders: {
              $sum: { $cond: ["$is_shipped", 1, 0] }
            },
            late_shipments: {
              $sum: { $cond: ["$is_late_shipment", 1, 0] }
            },
            net_revenue_usd: { $sum: "$order_net_usd" }
          }
        },
        {
          $project: {
            _id: 0,
            store_id: "$_id",
            total_orders: 1,
            completed_orders: 1,
            rejected_orders: 1,
            shipped_orders: 1,
            late_shipments: 1,
            late_sla_pct: {
              $cond: [
                { $gt: ["$shipped_orders", 0] },
                { $round: [{ $multiply: [{ $divide: ["$late_shipments", "$shipped_orders"] }, 100] }, 2] },
                0
              ]
            },
            net_revenue_usd: { $round: ["$net_revenue_usd", 2] }
          }
        },
        { $sort: { store_id: 1 } }
      ],
      category_revenue_mix: [
        { $unwind: "$items" },
        {
          $group: {
            _id: "$items.category",
            units_sold: { $sum: "$items.quantity" },
            gross_usd: {
              $sum: { $multiply: ["$items.quantity", "$items.unit_price"] }
            },
            net_usd: {
              $sum: {
                $multiply: [
                  "$items.quantity",
                  "$items.unit_price",
                  { $subtract: [1, "$items.discount"] }
                ]
              }
            }
          }
        },
        {
          $project: {
            _id: 0,
            category: "$_id",
            units_sold: 1,
            gross_usd: { $round: ["$gross_usd", 2] },
            net_usd: { $round: ["$net_usd", 2] }
          }
        },
        { $sort: { net_usd: -1 } }
      ]
    }
  }
]).toArray();

printjson({
  typed_filter_audit: {
    rejected_int32_match: rejectedTypedCount,
    rejected_string_match: rejectedStringMismatchCount
  },
  analytics: orderAnalytics
});
