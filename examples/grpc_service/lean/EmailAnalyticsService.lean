import Analytics
import Grpc
import GrpcServiceExample.analytics_service

namespace EmailAnalyticsService

def service : _root_.«emailanalytics».«EmailAnalytics» := {
  handleVerifyUserEmailGroup := fun _ req =>
    Grpc.GrpcM.ofIO <| Analytics.verifyUserEmailGroup req.user_id
}

end EmailAnalyticsService
