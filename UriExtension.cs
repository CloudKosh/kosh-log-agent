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

        var ub = new UriBuilder(uri!);
        var search = ub.Query;
        if (!string.IsNullOrEmpty(search))
        {
            ub = new UriBuilder(new Uri(uri!, path))
            {
                Query = search
            };
        }
        return ub.Uri;
    }

}
