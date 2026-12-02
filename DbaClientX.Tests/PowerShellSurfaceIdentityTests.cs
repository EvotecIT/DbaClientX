using DbaAsyncPSCmdlet = DBAClientX.PowerShell.AsyncPSCmdlet;
using FabricAsyncPSCmdlet = FabricClientX.PowerShell.AsyncPSCmdlet;
using Xunit;

public sealed class PowerShellSurfaceIdentityTests
{
    [Fact]
    public void AsyncCmdletBasesRemainBrandSpecificWhenBothAssembliesAreReferenced()
    {
        Assert.Equal("DBAClientX.PowerShell.AsyncPSCmdlet", typeof(DbaAsyncPSCmdlet).FullName);
        Assert.Equal("FabricClientX.PowerShell.AsyncPSCmdlet", typeof(FabricAsyncPSCmdlet).FullName);
        Assert.NotEqual(typeof(DbaAsyncPSCmdlet), typeof(FabricAsyncPSCmdlet));

        Assert.True(typeof(DbaAsyncPSCmdlet).IsAssignableFrom(typeof(DBAClientX.PowerShell.CmdletGetDbaXMetadata)));
        Assert.False(typeof(FabricAsyncPSCmdlet).IsAssignableFrom(typeof(DBAClientX.PowerShell.CmdletGetDbaXMetadata)));
        Assert.Equal("DBAClientX.PowerShell.DbaXSqlServerConnectionCmdlet", typeof(DBAClientX.PowerShell.CmdletGetDbaXMetadata).BaseType!.FullName);
        Assert.Equal(
            typeof(FabricAsyncPSCmdlet),
            typeof(FabricClientX.PowerShell.CmdletGetFabricXWorkspace).BaseType);
    }
}
