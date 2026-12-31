/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using DubboNet.Clients.DataModle;
using MyCommonHelper;
using System;
using System.Net;

namespace DubboNet.Registry
{
    // ZooKeeper child names and classic etcd provider keys contain the same
    // form-encoded URL. Preserve the existing ZooKeeper acceptance rules.
    internal static class ProviderUrlParser
    {
        internal static bool TryParse(string child, out DubboServiceEndPointInfo endpoint)
        {
            endpoint = null;
            if (!child.StartsWith("dubbo%3A%2F%2F", StringComparison.Ordinal)
                && !child.StartsWith("tri%3A%2F%2F", StringComparison.Ordinal))
            {
                MyLogger.LogWarning($"[GetSeviceProviderEndPoints] childrenResult.Children formate error {child}");
                return false;
            }

            string providerUrl = System.Web.HttpUtility.UrlDecode(child, System.Text.Encoding.UTF8);
            if (!Uri.TryCreate(providerUrl, UriKind.Absolute, out Uri endpointUri))
            {
                MyLogger.LogWarning($"[GetSeviceProviderEndPoints] Uri.TryCreate error {child}");
                return false;
            }
            if (!IPAddress.TryParse(endpointUri.Host, out _))
            {
                MyLogger.LogWarning($"[GetSeviceProviderEndPoints] IPAddress.TryParse error {child}");
                return false;
            }
            if (endpointUri.Port <= 0)
            {
                MyLogger.LogWarning($"[GetSeviceProviderEndPoints] Invalid provider port {child}");
                return false;
            }
            endpoint = DubboServiceEndPointInfo.GetDubboServiceEndPointInfo(endpointUri);
            return true;
        }
    }
}
