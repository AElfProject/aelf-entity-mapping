using AElf.EntityMapping.Elasticsearch.Options;
using AElf.EntityMapping.Elasticsearch.Repositories;
using AElf.EntityMapping.Elasticsearch.Services;
using AElf.EntityMapping.Elasticsearch.Sharding;
using AElf.EntityMapping.Repositories;
using AElf.EntityMapping.Sharding;
using Microsoft.Extensions.DependencyInjection;
using Volo.Abp;
using Volo.Abp.Caching;
using Volo.Abp.Modularity;

namespace AElf.EntityMapping.Elasticsearch;

[DependsOn(
    typeof(AElfEntityMappingModule),
    typeof(AbpCachingModule)
)]
public class AElfEntityMappingElasticsearchModule : AbpModule
{
    public override void ConfigureServices(ServiceConfigurationContext context)
    {
        var services = context.Services;
        services.AddTransient(typeof(IEntityMappingRepository<,>), typeof(ElasticsearchRepository<,>));
        services.AddTransient(typeof(IElasticsearchRepository<,>), typeof(ElasticsearchRepository<,>));
        services.AddTransient(typeof(ICollectionNameProvider<>), typeof(ElasticsearchCollectionNameProvider<>));
        services.AddSingleton(typeof (IShardingKeyProvider<>), typeof (ShardingKeyProvider<>));
        services.AddSingleton(typeof(IElasticsearchQueryableFactory<>), typeof(ElasticsearchQueryableFactory<>));
        services.AddSingleton(typeof (IShardingCollectionTailProvider<>), typeof (ShardingCollectionTailProvider<>));
        var configuration = context.Services.GetConfiguration();
        var elasticsearchConfiguration = configuration.GetSection("Elasticsearch");
        Configure<ElasticsearchOptions>(options =>
        {
            // Binding appends to existing lists; explicit URI entries must replace the default node.
            if (elasticsearchConfiguration.GetSection(nameof(ElasticsearchOptions.Uris)).GetChildren()
                .Any(uri => uri.Value != null))
                options.Uris = new List<string>();
        });
        Configure<ElasticsearchOptions>(elasticsearchConfiguration);
    }

    public override void OnPreApplicationInitialization(ApplicationInitializationContext context)
    {
        var ensureIndexBuildService = context.ServiceProvider.GetService<IEnsureIndexBuildService>();
        ensureIndexBuildService?.EnsureIndexesCreate();
    }
}