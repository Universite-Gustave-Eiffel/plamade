<?xml version="1.0" encoding="UTF-8"?>
<StyledLayerDescriptor version="1.0.0"
    xsi:schemaLocation="http://www.opengis.net/sld StyledLayerDescriptor.xsd"
    xmlns="http://www.opengis.net/sld"
    xmlns:ogc="http://www.opengis.net/ogc"
    xmlns:xlink="http://www.w3.org/1999/xlink"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <NamedLayer>
    <Name>completion_departements</Name>
    <UserStyle>
      <FeatureTypeStyle>

        <!-- 1. Contours du département -->
        <Rule>
          <PolygonSymbolizer>
            <Stroke>
              <CssParameter name="stroke">#333333</CssParameter>
              <CssParameter name="stroke-width">1.5</CssParameter>
            </Stroke>
          </PolygonSymbolizer>
        </Rule>

        <!-- 2. Étiquette multi-lignes optimisée pour le WMS tuilé -->
        <Rule>
          <TextSymbolizer>
            <Label>
              <ogc:Function name="Concatenate">
                <ogc:PropertyName>nom_dep</ogc:PropertyName>
                <ogc:Literal>&#xA;Route : </ogc:Literal>
                <ogc:PropertyName>routier_completed</ogc:PropertyName>
                <ogc:Literal> / </ogc:Literal>
                <ogc:PropertyName>routier_total</ogc:PropertyName>
                <ogc:Literal> (</ogc:Literal>
                <ogc:PropertyName>routier_pct</ogc:PropertyName>
                <ogc:Literal> %)</ogc:Literal>
                <ogc:Literal>&#xA;Train : </ogc:Literal>
                <ogc:PropertyName>ferro_completed</ogc:PropertyName>
                <ogc:Literal> / </ogc:Literal>
                <ogc:PropertyName>ferro_total</ogc:PropertyName>
                <ogc:Literal> (</ogc:Literal>
                <ogc:PropertyName>ferro_pct</ogc:PropertyName>
                <ogc:Literal> %)</ogc:Literal>
              </ogc:Function>
            </Label>

            <Font>
              <CssParameter name="font-family">Arial</CssParameter>
              <CssParameter name="font-size">24</CssParameter> <!-- Taille doublée -->
              <CssParameter name="font-weight">bold</CssParameter>
            </Font>

            <LabelPlacement>
              <PointPlacement>
                <AnchorPoint>
                  <AnchorPointX>0.5</AnchorPointX>
                  <AnchorPointY>0.5</AnchorPointY>
                </AnchorPoint>
              </PointPlacement>
            </LabelPlacement>

            <Halo>
              <Radius>3</Radius>
              <Fill>
                <CssParameter name="fill">#FFFFFF</CssParameter>
              </Fill>
            </Halo>

            <Fill>
              <CssParameter name="fill">#000000</CssParameter>
            </Fill>

            <!-- OPTIONS CRITIQUES POUR LE TUILÉ (WMS-T) -->

            <!-- Force le calcul de l'étiquette même si le point d'ancrage est hors tuile -->
            <VendorOption name="partials">true</VendorOption>

            <!-- Évite que l'étiquette soit répétée sur chaque tuile du même département -->
            <VendorOption name="group">yes</VendorOption>

            <!-- Assure que l'étiquette est placée à l'intérieur du polygone -->
            <VendorOption name="goodnessOfFit">0.3</VendorOption>

            <!-- Permet de déborder un peu de la géométrie si nécessaire -->
            <VendorOption name="conflictResolution">true</VendorOption>

            <!-- Empêche de couper l'étiquette en bord de tuile (très important avec buffer) -->
            <VendorOption name="labelAllGroup">true</VendorOption>

          </TextSymbolizer>
        </Rule>

      </FeatureTypeStyle>
    </UserStyle>
  </NamedLayer>
</StyledLayerDescriptor>
