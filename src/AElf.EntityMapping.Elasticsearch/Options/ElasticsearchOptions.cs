using Elasticsearch.Net;

namespace AElf.EntityMapping.Elasticsearch.Options;

public class ElasticsearchOptions
{
    public List<string> Uris { get; set; } = new List<string> { "http://127.0.0.1:9200" };
    public int NumberOfShards { get; set; } = 1;
    public int NumberOfReplicas { get; set; } = 1;
    public Refresh Refresh { get; set; } = Refresh.False;
    public int MaxResultWindow { get; set; } = 10000;
    public int TermsArrayMaxLength { get; set; } = 100;

    /// <summary>
    /// Username for HTTP basic authentication. Ignored when <see cref="ApiKey"/> is set.
    /// </summary>
    public string Username { get; set; }

    /// <summary>
    /// Password for HTTP basic authentication.
    /// </summary>
    public string Password { get; set; }

    /// <summary>
    /// Base64-encoded API key ("id:api_key"), as returned in the "encoded" field of the create API key response.
    /// Takes precedence over <see cref="Username"/>/<see cref="Password"/>.
    /// </summary>
    public string ApiKey { get; set; }

    /// <summary>
    /// SHA-256 fingerprint of the CA certificate (or the node certificate) to trust, e.g. for a cluster
    /// that uses a private CA. Any certificate in the presented chain may match.
    /// </summary>
    public string CertificateFingerprint { get; set; }

    /// <summary>
    /// Sends the REST API compatibility header, recommended when this 7.x client talks to an Elasticsearch 8.x server.
    /// Disabled by default to keep the current behaviour.
    /// </summary>
    public bool EnableApiVersioningHeader { get; set; }
}
