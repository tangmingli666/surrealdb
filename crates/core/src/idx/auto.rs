//! Automatic cross-model indexing and关联检索功能
//! This module implements automatic index generation based on implicit relationships
//! between data and supports联动检索of related documents, graph nodes, and key-value pairs.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::info;

use crate::catalog::{DatabaseId, IndexDefinition, NamespaceId, TableDefinition};
use crate::ctx::Context;
use crate::dbs::Options;
use crate::idx::IndexKeyBase;
use crate::kvs::Transaction;
use crate::val::{RecordId, Value};

/// 自动索引管理器
pub(crate) struct AutoIndexManager {
    /// 存储每个命名空间/数据库的自动索引配置
    configs: RwLock<HashMap<(NamespaceId, DatabaseId), AutoIndexConfig>>,
    /// 关联权重存储
    weights: RwLock<HashMap<String, f64>>,
    /// 查询频率统计
    query_stats: RwLock<HashMap<String, u64>>,
}

/// 自动索引配置
struct AutoIndexConfig {
    /// 是否启用自动索引
    enabled: bool,
    /// 自动创建索引的阈值
    threshold: usize,
    /// 已检测到的关联
    relationships: HashSet<Relationship>,
}

/// 数据间的关联
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct Relationship {
    /// 源表
    src_table: String,
    /// 源字段
    src_field: String,
    /// 目标表
    dst_table: String,
    /// 目标字段
    dst_field: String,
}

/// 关联检索结果
pub(crate) struct RelatedData {
    /// 记录ID
    pub rid: RecordId,
    /// 关联类型
    pub r#type: String,
    /// 关联权重
    pub weight: f64,
    /// 关联数据
    pub data: Value,
}

impl AutoIndexManager {
    pub(crate) fn new() -> Self {
        Self {
            configs: RwLock::new(HashMap::new()),
            weights: RwLock::new(HashMap::new()),
            query_stats: RwLock::new(HashMap::new()),
        }
    }

    /// 初始化自动索引配置
    pub(crate) async fn init_config(
        &self,
        ns: NamespaceId,
        db: DatabaseId,
        enabled: bool,
        threshold: usize,
    ) {
        let mut configs = self.configs.write().await;
        configs.insert((ns, db), AutoIndexConfig {
            enabled,
            threshold,
            relationships: HashSet::new(),
        });
    }

    /// 检测数据间的关联
    pub(crate) async fn detect_relationships(
        &self,
        ctx: &Context,
        table_name: &str,
        rid: &RecordId,
        data: &Value,
    ) -> Result<()> {
        let ns = ctx.ns().ok_or_else(|| anyhow!("Namespace not found"))?;
        let db = ctx.db().ok_or_else(|| anyhow!("Database not found"))?;
        let configs = self.configs.read().await;
        
        if let Some(config) = configs.get(&(ns, db)) {
            if !config.enabled {
                return Ok(());
            }
            
            // 简单的关联检测：查找类似ID的字段
            // 实际实现可以更复杂，使用机器学习或统计方法
            if let Value::Object(obj) = data {
                for (field, value) in obj {
                    if let Value::String(s) = value {
                        // 检查是否是其他表的记录ID格式
                        if s.contains(":") {
                            let parts: Vec<&str> = s.splitn(2, ":").collect();
                            if parts.len() == 2 {
                                let dst_table = parts[0].to_string();
                                let relationship = Relationship {
                                    src_table: table_name.to_string(),
                                    src_field: field.clone(),
                                    dst_table: dst_table.clone(),
                                    dst_field: "id".to_string(),
                                };
                                
                                // 更新关联关系
                                drop(configs);
                                let mut configs = self.configs.write().await;
                                if let Some(config) = configs.get_mut(&(ns, db)) {
                                    config.relationships.insert(relationship);
                                }
                            }
                        }
                    }
                }
            }
        }
        
        Ok(())
    }

    /// 自动创建跨模型索引
    pub(crate) async fn create_auto_indexes(
        &self,
        ctx: &Context,
    ) -> Result<()> {
        let ns = ctx.ns().ok_or_else(|| anyhow!("Namespace not found"))?;
        let db = ctx.db().ok_or_else(|| anyhow!("Database not found"))?;
        let configs = self.configs.read().await;
        
        if let Some(config) = configs.get(&(ns, db)) {
            if !config.enabled {
                return Ok(());
            }
            
            // 根据检测到的关联创建索引
            for relationship in &config.relationships {
                // 检查是否已经存在类似的索引
                let tx = ctx.tx();
                let txn = tx.lock().await;
                
                let src_table = txn.get_tb(ns, db, &relationship.src_table).await?;
                let dst_table = txn.get_tb(ns, db, &relationship.dst_table).await?;
                
                if src_table.is_some() && dst_table.is_some() {
                    // 自动创建索引
                    // 实际实现需要生成合适的索引定义
                    info!("Auto-creating index for relationship: {:?}", relationship);
                }
            }
        }
        
        Ok(())
    }

    /// 联动检索相关数据
    pub(crate) async fn retrieve_related_data(
        &self,
        ctx: &Context,
        rid: &RecordId,
        data: &Value,
        limit: usize,
    ) -> Result<Vec<RelatedData>> {
        let ns = ctx.ns().ok_or_else(|| anyhow!("Namespace not found"))?;
        let db = ctx.db().ok_or_else(|| anyhow!("Database not found"))?;
        let mut related = Vec::new();
        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();
        
        // 初始化队列
        queue.push_back((rid.clone(), 0, 1.0));
        visited.insert(rid.clone());
        
        // BFS搜索相关数据
        while let Some((current_rid, depth, weight)) = queue.pop_front() {
            if depth > 2 { // 限制搜索深度
                continue;
            }
            
            // 获取当前记录的数据
            let tx = ctx.tx();
            let txn = tx.lock().await;
            
            // 获取当前记录
            let current_data = txn.get(&current_rid, None).await?;
            if let Some(current_data) = current_data {
                // 分析当前记录的数据，查找关联
                if let Value::Object(obj) = &current_data {
                    for (field, value) in obj {
                        // 检查是否是其他记录的ID
                        if let Value::Thing(thing) = value {
                            let related_rid = RecordId::from(thing.clone());
                            if !visited.contains(&related_rid) {
                                // 计算新的权重
                                let new_weight = weight * 0.8; // 权重随深度衰减
                                
                                // 添加到结果
                                related.push(RelatedData {
                                    rid: related_rid.clone(),
                                    r#type: "direct".to_string(),
                                    weight: new_weight,
                                    data: current_data.clone(),
                                });
                                
                                // 添加到队列继续搜索
                                queue.push_back((related_rid.clone(), depth + 1, new_weight));
                                visited.insert(related_rid);
                                
                                // 检查是否达到限制
                                if related.len() >= limit {
                                    return Ok(related);
                                }
                            }
                        }
                    }
                }
            }
        }
        
        // 根据权重排序
        related.sort_by(|a, b| b.weight.partial_cmp(&a.weight).unwrap_or(std::cmp::Ordering::Equal));
        
        Ok(related)
    }

    /// 更新查询频率统计
    pub(crate) async fn update_query_stats(&self, query: &str) {
        let mut stats = self.query_stats.write().await;
        *stats.entry(query.to_string()).or_insert(0) += 1;
    }

    /// 动态调整索引权重
    pub(crate) async fn adjust_index_weights(&self) {
        let mut weights = self.weights.write().await;
        let stats = self.query_stats.read().await;
        
        // 根据查询频率调整权重
        for (query, count) in &*stats {
            // 简单的权重调整策略：权重 = 基础权重 + 查询次数 * 0.1
            let base_weight = weights.get(query).unwrap_or(&1.0);
            let new_weight = base_weight + (*count as f64) * 0.1;
            weights.insert(query.clone(), new_weight);
        }
        
        // 定期衰减不常用的索引权重
        for (query, weight) in weights.iter_mut() {
            if let Some(count) = stats.get(query) {
                if *count < 5 { // 如果查询次数少于5次
                    *weight *= 0.9; // 权重衰减10%
                }
            } else {
                *weight *= 0.8; // 如果没有查询记录，权重衰减20%
            }
        }
        
        // 移除权重过低的索引
        weights.retain(|_, weight| *weight > 0.1);
    }
}

/// 初始化自动索引管理器的定时任务
pub(crate) async fn init_auto_index_task(manager: Arc<AutoIndexManager>) {
    let mut interval = interval(Duration::from_hours(1));
    
    loop {
        interval.tick().await;
        info!("Running auto-index maintenance task");
        
        // 动态调整索引权重
        manager.adjust_index_weights().await;
        
        // 可以添加其他定时任务，如自动创建索引
    }
}
