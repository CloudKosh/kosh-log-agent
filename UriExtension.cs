using System;
using System.Collections.Generic;
using System.Text;

namespace DockerLogStoreAgent;

internal static class UriExtension
{

    public static Uri UpdatePath(this Uri? uri, string? path)
    {
        if(string.IsNullOrEmpty(path))
        {
            return uri!;
        }
        var combinedUri = new Uri(uri, path); 
        var ub = new UriBuilder(combinedUri);
        var search = ub.Query;
        if (!string.IsNullOrEmpty(search))
        {
            ub = new UriBuilder(combinedUri)
            {
                Query = search
            };
        }
        return ub.Uri;
    }

}
